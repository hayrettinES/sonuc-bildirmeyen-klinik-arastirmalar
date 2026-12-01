"""
ADIM 9c — PubMedBERT İnce Ayarı (PyTorch CUDA fp16, RTX 4050 6 GB).

Model: microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract-fulltext
Ayarlar:
  - max_length=384 (briefTitle + [SEP] + brief_summary + [SEP] + eligibility_criteria ->
    kesme otomatik olarak önce başlık+özeti korur, kalan bütçeyi uygunluk kriterine ayırır)
  - batch_size=16, gradient_accumulation_steps=2 (efektif batch=32)
  - lr=2e-5, warmup=%6, weight_decay=0.01, fp16, Windows DataLoader num_workers=0
  - İlk 200 adımda epoch süresi tahmini: > 30 dk ise eğitim örneklemi 25.000'e düşürülür
  - Her 500 adımda ara kayıt (checkpoint) -> kesilmede kaldığı yerden devam
  - (1) metin_maskeli (ANA model, en fazla 2 epoch, doğrulama AUC düşerse erken durdur)
  - (2) metin (maskesiz, 1 epoch, sızıntı karşılaştırması)

Çıktılar:
  - models/pubmedbert_kayip (en iyi maskeli model + tokenizer)
  - data/delta/_adim09c_val_bert.parquet
  - data/delta/_adim09c_test_bert.parquet
  - data/delta/_adim09c_bert.json
"""

from __future__ import annotations

import gc
import json
import math
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import torch
from sklearn.metrics import (
    average_precision_score,
    balanced_accuracy_score,
    brier_score_loss,
    f1_score,
    roc_auc_score,
)
from torch.utils.data import DataLoader, Dataset
from transformers import (
    AutoModelForSequenceClassification,
    AutoTokenizer,
    get_linear_schedule_with_warmup,
)

PROJE_KOKU = Path(__file__).resolve().parent.parent
METIN_DIZINI = PROJE_KOKU / "data" / "metin"
DELTA_KOK = PROJE_KOKU / "data" / "delta"
MODEL_HEDEF = PROJE_KOKU / "models" / "pubmedbert_kayip"
CKPT_DIZINI = PROJE_KOKU / "models" / "_bert_ckpt"
OZET_JSON = DELTA_KOK / "_adim09c_bert.json"
VAL_PARQUET = DELTA_KOK / "_adim09c_val_bert.parquet"
TEST_PARQUET = DELTA_KOK / "_adim09c_test_bert.parquet"

MODEL_ADI = "microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract-fulltext"
MAX_LEN = 384
BATCH_EGITIM = 16
GRAD_ACCUM = 2
BATCH_TAHMIN = 64
LR = 2e-5
WEIGHT_DECAY = 0.01
WARMUP_ORAN = 0.06
SEED = 42


def seed_ayarla(seed: int = SEED) -> None:
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)


def en_iyi_esik(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    en_t, en_ba = 0.5, -1.0
    for t in np.linspace(0.05, 0.95, 91):
        ba = balanced_accuracy_score(y_true, (y_prob >= t).astype(int))
        if ba > en_ba:
            en_ba = ba
            en_t = float(t)
    return round(en_t, 4)


def metrik_hesapla(y_true: np.ndarray, y_prob: np.ndarray, esik: float) -> dict[str, Any]:
    y_pred = (y_prob >= esik).astype(int)
    return {
        "roc_auc": round(float(roc_auc_score(y_true, y_prob)), 4),
        "pr_auc_kayboldu": round(float(average_precision_score(y_true, y_prob)), 4),
        "pr_auc_bildirildi": round(float(average_precision_score(1 - y_true, 1.0 - y_prob)), 4),
        "dengeli_dogruluk": round(float(balanced_accuracy_score(y_true, y_pred)), 4),
        "f1_kayboldu": round(float(f1_score(y_true, y_pred, pos_label=1, zero_division=0)), 4),
        "f1_bildirildi": round(float(f1_score(y_true, y_pred, pos_label=0, zero_division=0)), 4),
        "brier": round(float(brier_score_loss(y_true, y_prob)), 4),
        "esik": round(esik, 4),
    }


def tabakali_alt_orneklem(df: pd.DataFrame, hedef_n: int, seed: int = SEED) -> pd.DataFrame:
    if len(df) <= hedef_n:
        return df.reset_index(drop=True)
    p0 = float((df["etiket"] == 0).mean())
    n0 = int(round(hedef_n * p0))
    n1 = hedef_n - n0
    s0 = df[df["etiket"] == 0].sample(n=n0, random_state=seed)
    s1 = df[df["etiket"] == 1].sample(n=n1, random_state=seed)
    return pd.concat([s0, s1], ignore_index=True).sort_values("nctId").reset_index(drop=True)


class MetinVeriSeti(Dataset):
    def __init__(self, metinler: list[str], etiketler: np.ndarray) -> None:
        self.metinler = metinler
        self.etiketler = etiketler.astype(np.int64)

    def __len__(self) -> int:
        return len(self.metinler)

    def __getitem__(self, idx: int) -> tuple[str, int]:
        return self.metinler[idx], int(self.etiketler[idx])


def collate_olustur(tokenizer):
    def collate(batch: list[tuple[str, int]]) -> dict[str, torch.Tensor]:
        metinler, etiketler = zip(*batch)
        enc = tokenizer(
            list(metinler),
            padding=True,
            truncation=True,
            max_length=MAX_LEN,
            return_tensors="pt",
        )
        enc["labels"] = torch.tensor(etiketler, dtype=torch.long)
        return enc

    return collate


@torch.inference_mode()
def olasilik_tahmin_et(
    model: torch.nn.Module,
    loader: DataLoader,
    cihaz: torch.device,
) -> np.ndarray:
    model.eval()
    parcalar = []
    for batch in loader:
        girdiler = {k: v.to(cihaz, non_blocking=True) for k, v in batch.items() if k != "labels"}
        with torch.amp.autocast("cuda", enabled=(cihaz.type == "cuda")):
            logits = model(**girdiler).logits
            probs = torch.softmax(logits.float(), dim=-1)[:, 1]
        parcalar.append(probs.cpu().numpy())
    return np.concatenate(parcalar, axis=0)


def modeli_egit(
    etiket_adi: str,
    eg_df: pd.DataFrame,
    dog_df: pd.DataFrame,
    test_df: pd.DataFrame,
    metin_sutunu: str,
    max_epoch: int,
    tokenizer,
    cihaz: torch.device,
    model_kaydet: bool,
) -> dict[str, Any]:
    """Tek bir PubMedBERT modelini (maskeli veya ham) checkpoint destekli eğitir ve testte değerlendirir."""
    t_basla = time.monotonic()
    print(f"\n================ PubMedBERT Eğitimi: {etiket_adi} (max_epoch={max_epoch}) ================", flush=True)

    sonuc_ckpt_json = CKPT_DIZINI / f"sonuc_{etiket_adi}.json"
    val_npy = CKPT_DIZINI / f"val_p_{etiket_adi}.npy"
    test_npy = CKPT_DIZINI / f"test_p_{etiket_adi}.npy"

    if sonuc_ckpt_json.exists() and val_npy.exists() and test_npy.exists():
        print(f"  [CKPT] {etiket_adi} zaten tamamlanmış, kayıtlı sonuçlar yükleniyor.", flush=True)
        with sonuc_ckpt_json.open("r", encoding="utf-8") as f:
            oz = json.load(f)
        return {"ozet": oz, "val_p": np.load(val_npy), "test_p": np.load(test_npy)}

    seed_ayarla(SEED)
    collate_fn = collate_olustur(tokenizer)

    dog_loader = DataLoader(
        MetinVeriSeti(dog_df[metin_sutunu].tolist(), dog_df["etiket"].to_numpy()),
        batch_size=BATCH_TAHMIN,
        shuffle=False,
        num_workers=0,
        collate_fn=collate_fn,
    )
    test_loader = DataLoader(
        MetinVeriSeti(test_df[metin_sutunu].tolist(), test_df["etiket"].to_numpy()),
        batch_size=BATCH_TAHMIN,
        shuffle=False,
        num_workers=0,
        collate_fn=collate_fn,
    )

    aktif_eg_df = eg_df.copy()
    egitim_dusuruldu_25k = False
    tahmini_epoch_dk: float | None = None

    def kur_ve_loader(df_cur: pd.DataFrame):
        # Deterministik sıra için epoch bazlı karıştırma
        ds = MetinVeriSeti(df_cur[metin_sutunu].tolist(), df_cur["etiket"].to_numpy())
        g = torch.Generator()
        g.manual_seed(SEED)
        ld = DataLoader(
            ds,
            batch_size=BATCH_EGITIM,
            shuffle=True,
            generator=g,
            num_workers=0,
            collate_fn=collate_fn,
        )
        return ld

    model = AutoModelForSequenceClassification.from_pretrained(MODEL_ADI, num_labels=2).to(cihaz)
    eg_loader = kur_ve_loader(aktif_eg_df)
    toplam_opt_adim = math.ceil(len(eg_loader) / GRAD_ACCUM) * max_epoch

    no_decay = ["bias", "LayerNorm.weight"]
    param_gruplari = [
        {"params": [p for n, p in model.named_parameters() if not any(nd in n for nd in no_decay)], "weight_decay": WEIGHT_DECAY},
        {"params": [p for n, p in model.named_parameters() if any(nd in n for nd in no_decay)], "weight_decay": 0.0},
    ]
    optimizer = torch.optim.AdamW(param_gruplari, lr=LR)
    scheduler = get_linear_schedule_with_warmup(
        optimizer,
        num_warmup_steps=int(toplam_opt_adim * WARMUP_ORAN),
        num_training_steps=toplam_opt_adim,
    )
    scaler = torch.amp.GradScaler("cuda", enabled=(cihaz.type == "cuda"))

    if cihaz.type == "cuda":
        torch.cuda.reset_peak_memory_stats(cihaz)

    # Kesilme sonrası 500-adım checkpoint'i varsa yükle
    ckpt_pt = CKPT_DIZINI / f"adim_{etiket_adi}.pt"
    baslangic_epoch = 0
    atla_adim = 0
    en_iyi_val_auc = -1.0
    en_iyi_tau = 0.5
    en_iyi_epoch = 0
    epoch_loglari: list[dict[str, Any]] = []
    en_iyi_agirlik_yolu = CKPT_DIZINI / f"en_iyi_{etiket_adi}.pt"

    if ckpt_pt.exists():
        st = torch.load(ckpt_pt, map_location=cihaz, weights_only=False)
        egitim_dusuruldu_25k = bool(st.get("egitim_dusuruldu_25k", False))
        if egitim_dusuruldu_25k:
            aktif_eg_df = tabakali_alt_orneklem(eg_df, 25_000, seed=SEED)
            eg_loader = kur_ve_loader(aktif_eg_df)
            toplam_opt_adim = math.ceil(len(eg_loader) / GRAD_ACCUM) * max_epoch
            scheduler = get_linear_schedule_with_warmup(
                optimizer,
                num_warmup_steps=int(toplam_opt_adim * WARMUP_ORAN),
                num_training_steps=toplam_opt_adim,
            )
        model.load_state_dict(st["model"])
        optimizer.load_state_dict(st["optimizer"])
        scheduler.load_state_dict(st["scheduler"])
        scaler.load_state_dict(st["scaler"])
        baslangic_epoch = int(st["epoch"])
        atla_adim = int(st["step"])
        en_iyi_val_auc = float(st["en_iyi_val_auc"])
        en_iyi_tau = float(st["en_iyi_tau"])
        en_iyi_epoch = int(st["en_iyi_epoch"])
        epoch_loglari = list(st["epoch_loglari"])
        tahmini_epoch_dk = st.get("tahmini_epoch_dk")
        print(f"  [CKPT] Kaldığı yerden devam: epoch={baslangic_epoch+1}, adim={atla_adim}, en_iyi_val_AUC={en_iyi_val_auc:.4f}", flush=True)

    y_dog = dog_df["etiket"].to_numpy()
    y_test = test_df["etiket"].to_numpy()

    for ep in range(baslangic_epoch, max_epoch):
        t_ep0 = time.monotonic()
        model.train()
        optimizer.zero_grad(set_to_none=True)
        kayip_top = 0.0
        kayip_n = 0
        yeniden_baslat_25k = False

        for adim, batch in enumerate(eg_loader, 1):
            if ep == baslangic_epoch and adim <= atla_adim:
                continue

            girdiler = {k: v.to(cihaz, non_blocking=True) for k, v in batch.items()}
            with torch.amp.autocast("cuda", enabled=(cihaz.type == "cuda")):
                out = model(**girdiler)
                loss = out.loss / GRAD_ACCUM

            scaler.scale(loss).backward()
            kayip_top += float(out.loss.item())
            kayip_n += 1

            if adim % GRAD_ACCUM == 0 or adim == len(eg_loader):
                scaler.unscale_(optimizer)
                torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
                scaler.step(optimizer)
                scaler.update()
                scheduler.step()
                optimizer.zero_grad(set_to_none=True)

            # İlk 200 adımda epoch süresi tahmini (yalnız 1. epoch ve henüz 25k'ya düşürülmediyse)
            if ep == 0 and adim == 200 and tahmini_epoch_dk is None:
                gecen_200 = time.monotonic() - t_ep0
                tahmini_epoch_dk = round((gecen_200 / 200.0) * len(eg_loader) / 60.0, 2)
                print(
                    f"  [Zaman Bütçesi] İlk 200 adım={gecen_200:.1f}s -> tahmini 1 epoch={tahmini_epoch_dk:.2f} dk "
                    f"(N={len(aktif_eg_df):,}, adim={len(eg_loader):,})",
                    flush=True,
                )
                if tahmini_epoch_dk > 30.0 and not egitim_dusuruldu_25k and len(aktif_eg_df) > 25_000:
                    print("  [Zaman Bütçesi] > 30 dk! Eğitim örneklemi 25.000'e düşürülüp 1. epoch sıfırdan başlatılıyor.", flush=True)
                    yeniden_baslat_25k = True
                    break

            if adim % 500 == 0:
                ort_l = kayip_top / max(1, kayip_n)
                gec = time.monotonic() - t_ep0
                print(f"  Epoch {ep+1}/{max_epoch} | adım {adim}/{len(eg_loader)} | loss={ort_l:.4f} | {gec:.1f}s", flush=True)
                torch.save(
                    {
                        "epoch": ep,
                        "step": adim,
                        "model": model.state_dict(),
                        "optimizer": optimizer.state_dict(),
                        "scheduler": scheduler.state_dict(),
                        "scaler": scaler.state_dict(),
                        "en_iyi_val_auc": en_iyi_val_auc,
                        "en_iyi_tau": en_iyi_tau,
                        "en_iyi_epoch": en_iyi_epoch,
                        "epoch_loglari": epoch_loglari,
                        "egitim_dusuruldu_25k": egitim_dusuruldu_25k,
                        "tahmini_epoch_dk": tahmini_epoch_dk,
                    },
                    ckpt_pt,
                )

        if yeniden_baslat_25k:
            egitim_dusuruldu_25k = True
            aktif_eg_df = tabakali_alt_orneklem(eg_df, 25_000, seed=SEED)
            eg_loader = kur_ve_loader(aktif_eg_df)
            model = AutoModelForSequenceClassification.from_pretrained(MODEL_ADI, num_labels=2).to(cihaz)
            toplam_opt_adim = math.ceil(len(eg_loader) / GRAD_ACCUM) * max_epoch
            param_gruplari = [
                {"params": [p for n, p in model.named_parameters() if not any(nd in n for nd in no_decay)], "weight_decay": WEIGHT_DECAY},
                {"params": [p for n, p in model.named_parameters() if any(nd in n for nd in no_decay)], "weight_decay": 0.0},
            ]
            optimizer = torch.optim.AdamW(param_gruplari, lr=LR)
            scheduler = get_linear_schedule_with_warmup(
                optimizer,
                num_warmup_steps=int(toplam_opt_adim * WARMUP_ORAN),
                num_training_steps=toplam_opt_adim,
            )
            scaler = torch.amp.GradScaler("cuda", enabled=(cihaz.type == "cuda"))
            # 25k ile yeniden dön
            return modeli_egit_25k_devam(
                etiket_adi, aktif_eg_df, dog_df, test_df, metin_sutunu, max_epoch, tokenizer, cihaz, model_kaydet, tahmini_epoch_dk
            )

        # Epoch sonu doğrulama
        atla_adim = 0
        val_p = olasilik_tahmin_et(model, dog_loader, cihaz)
        val_auc = float(roc_auc_score(y_dog, val_p))
        val_prb = float(average_precision_score(1 - y_dog, 1.0 - val_p))
        ep_sure = round(time.monotonic() - t_ep0, 2)
        ort_l = round(kayip_top / max(1, kayip_n), 4)
        epoch_loglari.append(
            {
                "epoch": ep + 1,
                "egitim_loss": ort_l,
                "dogrulama_roc_auc": round(val_auc, 4),
                "dogrulama_pr_bildirildi": round(val_prb, 4),
                "sure_sn": ep_sure,
            }
        )
        print(
            f"  --> Epoch {ep+1} bitti ({ep_sure:.1f}s) | loss={ort_l:.4f} | "
            f"val_ROC={val_auc:.4f} | val_PR(bild)={val_prb:.4f}",
            flush=True,
        )

        if val_auc > en_iyi_val_auc:
            en_iyi_val_auc = val_auc
            en_iyi_tau = en_iyi_esik(y_dog, val_p)
            en_iyi_epoch = ep + 1
            torch.save(model.state_dict(), en_iyi_agirlik_yolu)
            np.save(val_npy, val_p)
        else:
            print(f"  [Erken Durdurma] Doğrulama ROC-AUC düştü ({val_auc:.4f} <= {en_iyi_val_auc:.4f}), durduruluyor.", flush=True)
            break

        # Epoch sonu checkpoint güncelle
        torch.save(
            {
                "epoch": ep + 1,
                "step": 0,
                "model": model.state_dict(),
                "optimizer": optimizer.state_dict(),
                "scheduler": scheduler.state_dict(),
                "scaler": scaler.state_dict(),
                "en_iyi_val_auc": en_iyi_val_auc,
                "en_iyi_tau": en_iyi_tau,
                "en_iyi_epoch": en_iyi_epoch,
                "epoch_loglari": epoch_loglari,
                "egitim_dusuruldu_25k": egitim_dusuruldu_25k,
                "tahmini_epoch_dk": tahmini_epoch_dk,
            },
            ckpt_pt,
        )

    # En iyi epoch ağırlıklarını yükle -> gerekirse HuggingFace biçiminde kaydet -> tüm test setinde tahmin et
    model.load_state_dict(torch.load(en_iyi_agirlik_yolu, map_location=cihaz, weights_only=True))
    if model_kaydet:
        MODEL_HEDEF.mkdir(parents=True, exist_ok=True)
        model.save_pretrained(MODEL_HEDEF)
        tokenizer.save_pretrained(MODEL_HEDEF)
        print(f"  En iyi model kaydedildi -> {MODEL_HEDEF}", flush=True)

    t_inf0 = time.monotonic()
    test_p = olasilik_tahmin_et(model, test_loader, cihaz)
    inf_sure = round(time.monotonic() - t_inf0, 2)
    np.save(test_npy, test_p)
    val_p_best = np.load(val_npy)

    test_metrik = metrik_hesapla(y_test, test_p, esik=en_iyi_tau)
    vram_mb = round(torch.cuda.max_memory_allocated(cihaz) / (1024 * 1024), 1) if cihaz.type == "cuda" else 0.0
    toplam_sure = round(time.monotonic() - t_basla, 2)

    print(
        f"  [{etiket_adi}] EN İYİ EPOCH={en_iyi_epoch} | val_ROC={en_iyi_val_auc:.4f} | "
        f"TEST ROC={test_metrik['roc_auc']:.4f} PR(bild)={test_metrik['pr_auc_bildirildi']:.4f} "
        f"BalAcc={test_metrik['dengeli_dogruluk']:.4f} Brier={test_metrik['brier']:.4f} | "
        f"VRAM_tepe={vram_mb} MB | inf={inf_sure}s | toplam={toplam_sure}s",
        flush=True,
    )

    oz = {
        "etiket_adi": etiket_adi,
        "metin_sutunu": metin_sutunu,
        "egitim_n": int(len(aktif_eg_df)),
        "egitim_dusuruldu_25k": egitim_dusuruldu_25k,
        "tahmini_epoch_dk_200adim": tahmini_epoch_dk,
        "dogrulama_n": int(len(dog_df)),
        "test_n": int(len(test_df)),
        "en_iyi_epoch": en_iyi_epoch,
        "dogrulama_roc_auc": round(en_iyi_val_auc, 4),
        "epoch_loglari": epoch_loglari,
        "test_metrik": test_metrik,
        "vram_tepe_mb": vram_mb,
        "tahmin_sure_sn": inf_sure,
        "toplam_sure_sn": toplam_sure,
    }
    with sonuc_ckpt_json.open("w", encoding="utf-8") as f:
        json.dump(oz, f, ensure_ascii=False, indent=2)

    if ckpt_pt.exists():
        ckpt_pt.unlink()

    del model, optimizer, scheduler, scaler
    gc.collect()
    if cihaz.type == "cuda":
        torch.cuda.empty_cache()

    return {"ozet": oz, "val_p": val_p_best, "test_p": test_p}


def modeli_egit_25k_devam(
    etiket_adi: str,
    eg_25k: pd.DataFrame,
    dog_df: pd.DataFrame,
    test_df: pd.DataFrame,
    metin_sutunu: str,
    max_epoch: int,
    tokenizer,
    cihaz: torch.device,
    model_kaydet: bool,
    ilk_tahmin_dk: float,
) -> dict[str, Any]:
    """25k alt örnekleme düşüldüğünde temiz başlangıç."""
    res = modeli_egit(etiket_adi, eg_25k, dog_df, test_df, metin_sutunu, max_epoch, tokenizer, cihaz, model_kaydet)
    res["ozet"]["egitim_dusuruldu_25k"] = True
    res["ozet"]["ilk_40k_tahmini_epoch_dk"] = ilk_tahmin_dk
    with (CKPT_DIZINI / f"sonuc_{etiket_adi}.json").open("w", encoding="utf-8") as f:
        json.dump(res["ozet"], f, ensure_ascii=False, indent=2)
    return res


def main() -> int:
    baslangic = time.monotonic()
    CKPT_DIZINI.mkdir(parents=True, exist_ok=True)
    DELTA_KOK.mkdir(parents=True, exist_ok=True)

    cihaz = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    gpu_ad = torch.cuda.get_device_name(0) if cihaz.type == "cuda" else "CPU"
    print(f"Cihaz: {cihaz} ({gpu_ad})", flush=True)

    eg_df = pd.read_parquet(METIN_DIZINI / "egitim.parquet")
    dog_df = pd.read_parquet(METIN_DIZINI / "dogrulama.parquet").sort_values("nctId").reset_index(drop=True)
    test_df = pd.read_parquet(METIN_DIZINI / "test.parquet").sort_values("nctId").reset_index(drop=True)
    print(f"Veriler yüklendi: egitim={len(eg_df):,}, dogrulama={len(dog_df):,}, test={len(test_df):,}", flush=True)

    tokenizer = AutoTokenizer.from_pretrained(MODEL_ADI)

    # (1) ANA MODEL: metin_maskeli, en fazla 2 epoch
    son_maskeli = modeli_egit(
        etiket_adi="maskeli",
        eg_df=eg_df,
        dog_df=dog_df,
        test_df=test_df,
        metin_sutunu="metin_maskeli",
        max_epoch=2,
        tokenizer=tokenizer,
        cihaz=cihaz,
        model_kaydet=True,
    )

    # (2) SIZINTI KARŞILAŞTIRMASI: maskesiz metin, 1 epoch (süre uygunsa)
    gecen_dk = (time.monotonic() - baslangic) / 60.0
    son_ham = None
    ham_atlandi_nedeni = None
    if gecen_dk <= 65.0:
        eg_ham_df = (
            tabakali_alt_orneklem(eg_df, 25_000, seed=SEED)
            if son_maskeli["ozet"]["egitim_dusuruldu_25k"]
            else eg_df
        )
        son_ham = modeli_egit(
            etiket_adi="ham",
            eg_df=eg_ham_df,
            dog_df=dog_df,
            test_df=test_df,
            metin_sutunu="metin",
            max_epoch=1,
            tokenizer=tokenizer,
            cihaz=cihaz,
            model_kaydet=False,
        )
    else:
        ham_atlandi_nedeni = f"İlk model {gecen_dk:.1f} dk sürdüğü için maskesiz karşılaştırma zaman bütçesi nedeniyle atlandı."
        print(f"  [Zaman Bütçesi] {ham_atlandi_nedeni}", flush=True)

    # Doğrulama ve test olasılıklarını parquet'e kaydet
    val_out = pd.DataFrame(
        {
            "nctId": dog_df["nctId"].tolist(),
            "etiket": dog_df["etiket"].to_numpy(dtype=np.int32),
            "p_bert_maskeli": son_maskeli["val_p"],
        }
    )
    test_out = pd.DataFrame(
        {
            "nctId": test_df["nctId"].tolist(),
            "etiket": test_df["etiket"].to_numpy(dtype=np.int32),
            "p_bert_maskeli": son_maskeli["test_p"],
        }
    )
    if son_ham is not None:
        val_out["p_bert_ham"] = son_ham["val_p"]
        test_out["p_bert_ham"] = son_ham["test_p"]

    val_out.to_parquet(VAL_PARQUET, index=False)
    test_out.to_parquet(TEST_PARQUET, index=False)

    toplam_sn = round(time.monotonic() - baslangic, 2)
    ozet = {
        "model_adi": MODEL_ADI,
        "gpu": gpu_ad,
        "hiperparametreler": {
            "max_length": MAX_LEN,
            "batch_size": BATCH_EGITIM,
            "grad_accum": GRAD_ACCUM,
            "lr": LR,
            "warmup_oran": WARMUP_ORAN,
            "weight_decay": WEIGHT_DECAY,
            "fp16": True,
        },
        "maskeli": son_maskeli["ozet"],
        "ham": son_ham["ozet"] if son_ham is not None else None,
        "ham_atlandi_nedeni": ham_atlandi_nedeni,
        "toplam_sure_sn": toplam_sn,
    }
    with OZET_JSON.open("w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False, indent=2)

    print(f"\nAdım 9c PubMedBERT tamamlandı ({toplam_sn:.2f} sn) -> {OZET_JSON}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

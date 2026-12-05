#!/usr/bin/env python3
"""Collecte massive EPA AirData.

Telecharge les fichiers quotidiens (daily) et horaires (hourly) de l'EPA
AQS AirData pour plusieurs polluants x annees, les decompresse en CSV bruts
dans data/raw/epa/ et tient un manifeste (tailles, nombre de lignes).

Format des URLs :
    https://aqs.epa.gov/aqsweb/airdata/{daily|hourly}_{code}_{annee}.zip

Polluants : ozone (44201), PM2.5 (88101), NO2 (42602), CO (42101).

Usage :
    python scripts/fetch_full_epa.py --dry-run --freq both --years 2022-2024
    python scripts/fetch_full_epa.py --freq daily --years 2018-2025
    python scripts/fetch_full_epa.py --freq hourly --pollutants co --years 2023

Un CSV deja present et non vide est ignore.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import threading
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

BASE_URL = "https://aqs.epa.gov/aqsweb/airdata/{freq}_{code}_{year}.zip"

# Polluants EPA (Parameter Code)
POLLUTANTS = {
    "ozone": "44201",
    "pm25": "88101",
    "no2": "42602",
    "co": "42101",
}

UA = {"User-Agent": "Mozilla/5.0 (tp-bigdata-fetch-full)"}
CHUNK = 1 << 20  # 1 Mo
MANIFEST = "MANIFEST.tsv"

_print_lock = threading.Lock()


def log(msg: str) -> None:
    with _print_lock:
        print(msg, flush=True)


def parse_years(spec: str) -> list[int]:
    """'2018-2025', '2018,2020,2023' ou mélange '2018-2020,2023'."""
    years: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        if "-" in part:
            lo, hi = part.split("-")
            years.update(range(int(lo), int(hi) + 1))
        elif part:
            years.add(int(part))
    if not years:
        raise SystemExit(f"--years invalide : {spec!r}")
    return sorted(years)


def human(n: float) -> str:
    for unit in ("o", "Ko", "Mo", "Go"):
        if abs(n) < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} To"


def build_plan(freqs: list[str], pollutant_names: list[str], years: list[int],
               out: Path) -> list[dict]:
    plan = []
    for freq in freqs:
        for name in pollutant_names:
            code = POLLUTANTS[name]
            for year in years:
                csv_name = f"{freq}_{code}_{year}.csv"
                plan.append({
                    "name": csv_name,
                    "url": BASE_URL.format(freq=freq, code=code, year=year),
                    "zip": out / f"{csv_name}.zip",
                    "csv": out / csv_name,
                })
    return plan


def head_size(url: str) -> tuple[bool, int]:
    """Taille compressée via requête HEAD (None si fichier indisponible)."""
    req = urllib.request.Request(url, headers=UA, method="HEAD")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return True, int(r.headers.get("Content-Length", 0))
    except (urllib.error.HTTPError, urllib.error.URLError, OSError):
        return False, 0


def download(url: str, zip_path: Path, retries: int) -> int:
    """Telecharge en streaming vers zip_path. Retourne la taille du zip."""
    tmp = zip_path.with_name(zip_path.name + ".part")
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=120) as r, tmp.open("wb") as f:
                while True:
                    chunk = r.read(CHUNK)
                    if not chunk:
                        break
                    f.write(chunk)
            tmp.replace(zip_path)
            return zip_path.stat().st_size
        except urllib.error.HTTPError as e:
            tmp.unlink(missing_ok=True)
            if e.code in (403, 404):
                # fichier inexistant pour ce couple (polluant, annee) : inutile de reessayer
                raise
            last_err = e
        except (urllib.error.URLError, OSError) as e:
            tmp.unlink(missing_ok=True)
            last_err = e
        if attempt < retries:
            time.sleep(5 * attempt)
    raise RuntimeError(f"echec apres {retries} tentatives ({last_err})")


def extract_zip(zip_path: Path, csv_path: Path) -> tuple[int, int]:
    """Extrait le CSV principal du zip. Retourne (octets, lignes)."""
    tmp = csv_path.with_name(csv_path.name + ".part")
    with zipfile.ZipFile(zip_path) as zf:
        csvs = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csvs:
            raise RuntimeError(f"aucun CSV dans {zip_path.name}")
        # le CSV de donnees est le plus gros contenu de l'archive
        name = max(csvs, key=lambda n: zf.getinfo(n).file_size)
        lines = 0
        with zf.open(name) as src, tmp.open("wb") as dst:
            while True:
                chunk = src.read(CHUNK)
                if not chunk:
                    break
                dst.write(chunk)
                lines += chunk.count(b"\n")
    tmp.replace(csv_path)
    return csv_path.stat().st_size, lines


def process(task: dict, keep_zip: bool, retries: int) -> dict:
    res = dict(task, status="", zip_bytes=0, csv_bytes=0, lines=0, seconds=0.0)
    csv_path: Path = task["csv"]
    if csv_path.exists() and csv_path.stat().st_size > 0:
        res.update(status="deja present (ignore)",
                   csv_bytes=csv_path.stat().st_size)
        return res
    start = time.monotonic()
    try:
        res["zip_bytes"] = download(task["url"], task["zip"], retries)
        res["csv_bytes"], res["lines"] = extract_zip(task["zip"], csv_path)
    except urllib.error.HTTPError as e:
        res["status"] = f"indisponible (HTTP {e.code})"
        return res
    except Exception as e:  # noqa: BLE001 - on journalise et on continue
        res["status"] = f"ECHEC ({e})"
        return res
    if not keep_zip:
        task["zip"].unlink(missing_ok=True)
    res["seconds"] = round(time.monotonic() - start, 1)
    res["status"] = "ok"
    return res


def count_lines(path: Path) -> int:
    with path.open("rb") as f:
        return sum(chunk.count(b"\n") for chunk in iter(lambda: f.read(CHUNK), b""))


def load_manifest(out: Path) -> dict[str, tuple[int, int, int]]:
    """Lit MANIFEST.tsv (colonnes en octets bruts)."""
    path = out / MANIFEST
    manifest: dict[str, tuple[int, int, int]] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines()[1:]:
            parts = line.split("\t")
            if len(parts) == 4:
                try:
                    manifest[parts[0]] = (int(parts[1]), int(parts[2]), int(parts[3]))
                except ValueError:
                    pass  # ligne corrompue : ignoree
    return manifest


def save_manifest(out: Path, manifest: dict[str, tuple[int, int, int]]) -> None:
    path = out / MANIFEST
    rows = ["fichier\tzip_octets\tcsv_octets\tlignes"]
    for name in sorted(manifest):
        z, c, n = manifest[name]
        rows.append(f"{name}\t{z}\t{c}\t{n}")
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Collecte EPA AirData massive (daily/hourly, multi-polluants, multi-annees)")
    ap.add_argument("--years", default="2020-2025",
                    help="annees : '2018-2025', '2020,2023', '2018-2020,2023' (defaut : 2020-2025)")
    ap.add_argument("--pollutants", default="ozone,pm25,no2,co",
                    help="polluants, noms ou codes (defaut : tous)")
    ap.add_argument("--freq", default="daily", choices=["daily", "hourly", "both"],
                    help="frequence (defaut : daily)")
    ap.add_argument("--out", default="data/raw/epa", help="dossier de sortie")
    ap.add_argument("--workers", type=int, default=3, help="telechargements paralleles (defaut : 3)")
    ap.add_argument("--keep-zip", action="store_true", help="conserver les zips apres extraction")
    ap.add_argument("--retries", type=int, default=3, help="tentatives par fichier (defaut : 3)")
    ap.add_argument("--dry-run", action="store_true",
                    help="afficher le plan + tailles compresses sans telecharger")
    args = ap.parse_args()

    freqs = ["daily", "hourly"] if args.freq == "both" else [args.freq]
    wanted = [p.strip().lower() for p in args.pollutants.split(",") if p.strip()]
    codes = {v: k for k, v in POLLUTANTS.items()}
    names = [codes.get(w, w) for w in wanted]
    unknown = [w for w in names if w not in POLLUTANTS]
    if unknown:
        raise SystemExit(f"polluants inconnus : {', '.join(unknown)} "
                         f"(possibles : {', '.join(POLLUTANTS)})")

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    plan = build_plan(freqs, names, parse_years(args.years), out)

    print(f"Plan : {len(plan)} fichiers -> {out.resolve()}")

    if args.dry_run:
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
            sizes = list(pool.map(lambda t: head_size(t["url"]), plan))
        total = 0
        for task, (ok, size) in zip(plan, sizes):
            state = f"{human(size)} compresse" if ok else "ABSENT (404)"
            total += size if ok else 0
            print(f"  {task['name']:<28} {state}")
        print(f"\nTotal compresse disponible : {human(total)} "
              f"(ratio de decompression observe : x5 a x25 selon le polluant)")
        return

    started = time.monotonic()
    manifest = load_manifest(out)
    ok = skip = fail = 0
    csv_total = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(process, t, args.keep_zip, args.retries): t for t in plan}
        for i, fut in enumerate(concurrent.futures.as_completed(futures), 1):
            res = fut.result()
            name = res["name"]
            if res["status"] == "ok":
                ok += 1
                manifest[name] = (res["zip_bytes"], res["csv_bytes"], res["lines"])
                csv_total += res["csv_bytes"]
                log(f"[{i}/{len(plan)}] {name} : {human(res['zip_bytes'])} zip -> "
                    f"{human(res['csv_bytes'])} csv, {res['lines']:,} lignes "
                    f"({res['seconds']} s)")
            elif res["status"].startswith("deja"):
                skip += 1
                csv_total += res["csv_bytes"]
                if name not in manifest:
                    # fichier telecharge avant la creation du manifeste : zip inconnu (0)
                    manifest[name] = (0, res["csv_bytes"], count_lines(res["csv"]))
                log(f"[{i}/{len(plan)}] {name} : {res['status']}")
            else:
                fail += 1
                log(f"[{i}/{len(plan)}] {name} : {res['status']}")

    save_manifest(out, manifest)
    elapsed = time.monotonic() - started
    print(f"\nTermine en {elapsed:.0f} s : {ok} telecharges, {skip} ignores, "
          f"{fail} echecs. Volume CSV : {human(csv_total)}.")
    print(f"Manifeste : {(out / MANIFEST).resolve()}")
    if fail:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

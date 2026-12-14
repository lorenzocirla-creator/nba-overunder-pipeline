"""Linee dei bookmaker sui PUNTI dei giocatori (The Odds API, mercato player_points, bookmaker USA),
una lettura per ogni serata NBA: servono a verificare, dopo qualche settimana, se le stime dei
giocatori battono queste linee. Salva in dati/linee_giocatori_2026_27.csv.

Crediti: 1 per partita. Prima di leggere controlla i crediti rimasti (richiesta gratuita) e salta
la raccolta se dopo resterebbero meno di RISERVA crediti: quelli servono alle linee dei totali
(mercato.py e download_odds, ~5 al giorno) e il piano gratuito si blocca a 500 al mese.
Una sola raccolta per serata (data di New York): lanciarlo più volte non spende crediti in più.

Uso: python giocatori_linee.py [--forza]"""
from __future__ import annotations

import argparse
import json
import os
import statistics
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from config_season import DATA_DIR, SEASON_TAG
from team_names import to_abbr

API = "https://api.the-odds-api.com/v4/sports/basketball_nba"
USCITA = DATA_DIR / f"linee_giocatori_{SEASON_TAG}.csv"
STATO = Path(__file__).parent / "state" / "giocatori_linee.txt"
RISERVA = 80          # crediti da lasciare sempre alle linee dei totali
ORE_AVANTI = 20       # partite che iniziano entro queste ore (la serata NBA in arrivo)
NY = ZoneInfo("America/New_York")


def _chiave() -> str | None:
    if os.environ.get("ODDS_API_KEY"):
        return os.environ["ODDS_API_KEY"]
    try:
        cfg = json.loads((DATA_DIR / "odds_config.json").read_text())
        return cfg.get("api_key") or cfg.get("key")
    except (OSError, ValueError):
        return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--forza", action="store_true", help="raccoglie anche se già fatto per questa serata")
    a = ap.parse_args()
    chiave = _chiave()
    if not chiave:
        print("giocatori: chiave Odds API non configurata")
        return
    adesso = datetime.now(timezone.utc)
    # elenco partite: gratuito, e dice quanti crediti restano
    r = requests.get(f"{API}/events", params={"apiKey": chiave}, timeout=20)
    r.raise_for_status()
    rimasti = int(r.headers.get("x-requests-remaining", 0))
    partite = [e for e in r.json()
               if adesso < datetime.fromisoformat(e["commence_time"].replace("Z", "+00:00")) <= adesso + timedelta(hours=ORE_AVANTI)]
    if not partite:
        print(f"giocatori: nessuna partita nelle prossime {ORE_AVANTI} ore (crediti rimasti {rimasti})")
        return
    serata = datetime.fromisoformat(partite[0]["commence_time"].replace("Z", "+00:00")).astimezone(NY).date().isoformat()
    if not a.forza and STATO.exists() and STATO.read_text().strip() == serata:
        print(f"giocatori: serata {serata} già raccolta")
        return
    if rimasti - len(partite) < RISERVA:
        print(f"giocatori: SALTATO per proteggere i crediti ({rimasti} rimasti, {len(partite)} partite, riserva {RISERVA})")
        return
    righe = []
    ultimo = rimasti
    for e in partite:
        rr = requests.get(f"{API}/events/{e['id']}/odds", timeout=20,
                          params={"apiKey": chiave, "regions": "us", "markets": "player_points", "oddsFormat": "decimal"})
        ultimo = int(rr.headers.get("x-requests-remaining", ultimo))
        if rr.status_code != 200:
            print(f"giocatori: {e['away_team']} @ {e['home_team']} -> {rr.status_code}")
            continue
        inizio = datetime.fromisoformat(e["commence_time"].replace("Z", "+00:00"))
        per_giocatore: dict = {}
        for b in rr.json().get("bookmakers", []):
            for m in b.get("markets", []):
                for o in m.get("outcomes", []):
                    g = per_giocatore.setdefault(o.get("description"), {"linee": [], "over": [], "under": [], "libri": set()})
                    g["libri"].add(b["key"])
                    if o.get("point") is not None and o["name"] == "Over":
                        g["linee"].append(o["point"]); g["over"].append(o["price"])
                    elif o["name"] == "Under":
                        g["under"].append(o["price"])
        for nome, g in per_giocatore.items():
            if not g["linee"]:
                continue
            righe.append({
                "GAME_DATE": inizio.astimezone(NY).date().isoformat(),
                "HOME_TEAM": to_abbr(e["home_team"]), "AWAY_TEAM": to_abbr(e["away_team"]),
                "GIOCATORE": nome, "LINEA": statistics.median(g["linee"]),
                "QUOTA_OVER": round(statistics.median(g["over"]), 3),
                "QUOTA_UNDER": round(statistics.median(g["under"]), 3) if g["under"] else None,
                "N_BOOKMAKER": len(g["libri"]),
                "RILEVATO_IL": adesso.isoformat(timespec="seconds"),
                "ORE_AL_MATCH": round((inizio - adesso).total_seconds() / 3600, 1),
            })
    if righe:
        nuove = pd.DataFrame(righe)
        tutte = pd.concat([pd.read_csv(USCITA), nuove], ignore_index=True) if USCITA.exists() else nuove
        tutte.to_csv(USCITA, index=False)
        STATO.parent.mkdir(exist_ok=True)
        STATO.write_text(serata)
    print(f"giocatori: serata {serata}, {len(partite)} partite, {len(righe)} linee; crediti rimasti {ultimo}")


if __name__ == "__main__":
    main()

# download_full_schedule_espn.py
import requests
import pandas as pd
from datetime import date, timedelta
from config_season import SEASON_TAG, SEASON_START, SEASON_END
from team_names import to_abbr

BASE_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard?dates={}"

HEADERS = {"User-Agent": "Mozilla/5.0"}

def get_day_schedule(d):
    """Scarica tutte le partite per una singola data ESPN."""
    ymd = d.strftime("%Y%m%d")
    url = BASE_URL.format(ymd)

    try:
        js = requests.get(url, headers=HEADERS, timeout=20).json()
    except Exception:
        return []

    events = js.get("events", [])
    result = []

    for ev in events:
        game_id = ev.get("id")

        comp = ev.get("competitions", [{}])[0]
        teams = comp.get("competitors", [])

        if len(teams) != 2:
            continue

        home = [t for t in teams if t.get("homeAway") == "home"]
        away = [t for t in teams if t.get("homeAway") == "away"]

        if not home or not away:
            continue

        home_abbr = home[0]["team"]["abbreviation"]
        away_abbr = away[0]["team"]["abbreviation"]

        home_abbr = to_abbr(home_abbr)
        away_abbr = to_abbr(away_abbr)
        if not home_abbr or not away_abbr:
            continue  # partite non-NBA (All-Star, Rising Stars) o squadre TBD

        result.append({
            "GAME_DATE": d.strftime("%Y-%m-%d"),
            "GAME_ID": game_id,
            "HOME": home_abbr,
            "AWAY": away_abbr,
        })

    return result


def download_full_schedule():
    print("📅 Scarico l'intera stagione NBA 2025–26 da ESPN API...")

    start = SEASON_START
    end = SEASON_END

    all_games = []

    d = start
    while d <= end:
        games = get_day_schedule(d)
        print(f"{d} → {len(games)} partite")
        all_games.extend(games)
        d += timedelta(days=1)

    df = pd.DataFrame(all_games)
    df = df.sort_values(["GAME_DATE", "GAME_ID"], ignore_index=True)

    out_path = f"dati/schedule_full_{SEASON_TAG}.csv"
    df.to_csv(out_path, index=False)

    print("\n📁 Salvato:", out_path)
    print("📊 Partite totali trovate:", len(df))

    return df


def aggiorna(giorni_prima: int = 3, giorni_dopo: int = 21) -> None:
    """Riscarica da ESPN solo i giorni vicini e li sostituisce nel calendario: entrano le partite decise
    durante la stagione (NBA Cup a eliminazione, recuperi) ed escono quelle spostate. Il file scaricato
    a ottobre non le aveva: il 4/12/2026 i quarti di Cup PHI-ATL e SA-DAL mancavano dalle previsioni."""
    from pathlib import Path
    out_path = Path(__file__).parent / "dati" / f"schedule_full_{SEASON_TAG}.csv"
    vecchio = pd.read_csv(out_path, dtype={"GAME_ID": str})
    oggi = date.today()
    giorni = [oggi + timedelta(days=k) for k in range(-giorni_prima, giorni_dopo + 1)
              if SEASON_START <= oggi + timedelta(days=k) <= SEASON_END]
    nuove, letti = [], set()
    for d in giorni:
        js_ok = get_day_schedule(d)
        # una risposta vuota può essere un errore di rete: quel giorno resta com'era
        if js_ok:
            nuove.extend(js_ok)
            letti.add(d.strftime("%Y-%m-%d"))
    tenute = vecchio[~vecchio["GAME_DATE"].isin(letti)]
    df = pd.concat([tenute, pd.DataFrame(nuove, columns=vecchio.columns)], ignore_index=True)
    df = df.drop_duplicates("GAME_ID", keep="last").sort_values(["GAME_DATE", "GAME_ID"], ignore_index=True)
    prima = set(vecchio["GAME_ID"].astype(str))
    dopo = set(df["GAME_ID"].astype(str))
    df.to_csv(out_path, index=False)
    print(f"calendario ESPN: {len(letti)} giorni riletti, {len(dopo - prima)} partite nuove, {len(prima - dopo)} tolte")


if __name__ == "__main__":
    df = download_full_schedule()
    print(df.head(10))
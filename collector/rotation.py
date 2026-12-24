"""Prepare as-of airport and aircraft rotation features from BTS reporting carrier files."""
import argparse
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.csv as csv
import pyarrow.parquet as pq
import requests

ROOT = Path(__file__).resolve().parents[1] / "data/rotation"
URL = "https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{}_{}.zip"
KEY = ["fl_date", "airline", "fl_number", "origin", "dest", "crs_dep_time"]
BTS = dict(FlightDate="fl_date", Reporting_Airline="airline", Flight_Number_Reporting_Airline="fl_number",
           Origin="origin", Dest="dest", CRSDepTime="crs_dep_time", CRSArrTime="arr", CRSElapsedTime="duration",
           Tail_Number="tail", DepDelay="dep_delay", ArrDelay="arr_delay")


def fetch(root, period):
    path = root / "raw" / f"{period.year}-{period.month}.zip"
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        temp = path.with_suffix(".part")
        with requests.get(URL.format(period.year, period.month), stream=True, timeout=120) as response:
            response.raise_for_status()
            with temp.open("wb") as out:
                for block in response.iter_content(1024*1024):
                    out.write(block)
        with zipfile.ZipFile(temp) as archive:
            if archive.testzip():
                raise ValueError(f"invalid archive {period}")
        temp.replace(path)
    return path


def minutes(hhmm):
    return hhmm // 100 * 60 + hhmm % 100


def read_month(root, period):
    cached = root / "schedule" / f"{period}.parquet"
    if not cached.exists():
        with zipfile.ZipFile(fetch(root, period)) as archive:
            name, = [n for n in archive.namelist() if n.lower().endswith(".csv")]
            with archive.open(name) as stream:
                table = csv.read_csv(stream, convert_options=csv.ConvertOptions(
                    include_columns=list(BTS), column_types={"Tail_Number": "string"}))
        df = table.to_pandas(date_as_object=False).rename(columns=BTS)
        if not df.fl_date.dt.to_period("M").eq(period).all():
            raise ValueError("wrong BTS month")
        df = df.dropna(subset=["crs_dep_time", "arr", "duration"])
        dep = df.fl_date.to_numpy(dtype="datetime64[D]").astype("int64") * 1440 + minutes(df.crs_dep_time)
        arrival = minutes(df.arr)
        # Align scheduled local arrival to the nearest calendar day around
        # departure + scheduled duration. Compare events only at the same airport.
        df["start"] = dep
        df["end"] = arrival + 1440 * np.rint((dep + df.duration - arrival) / 1440).astype("int64")
        cached.parent.mkdir(exist_ok=True)
        df.to_parquet(cached, index=False)
    return pd.read_parquet(cached)


def patterns(past):
    """Previous month only, with a three-day embargo for early first-day forecasts."""
    known = past[
        past["tail"].str.fullmatch(r"N[A-Z0-9]{2,5}", na=False)]
    known = known[known.arr_delay.notna()]
    outbound = known[["tail", "airline", "origin", "dest", "fl_number", "start"]].sort_values("start")
    inbound = known[["tail", "airline", "dest", "fl_number", "end"]].rename(
        columns={"dest": "origin", "fl_number": "in_number"}).sort_values("end")
    pairs = pd.merge_asof(outbound, inbound, by=["tail", "airline", "origin"],
                          left_on="start", right_on="end", tolerance=240, allow_exact_matches=False)
    keys = ["airline", "origin", "dest", "fl_number"]
    totals = pairs.groupby(keys).size().rename("total")
    counts = pairs[pairs.start - pairs.end >= 15].groupby(keys + ["in_number"]).size().rename("n")
    best = counts.reset_index().sort_values(["n", "in_number"], ascending=[False, True]).drop_duplicates(keys)
    best = best[best.n >= 2].join(totals, on=keys)
    best["confidence"] = best.n / (best.total + 3)
    return best[keys + ["in_number", "confidence"]]


def neighbors(groups, target, times, issue, low, high):
    # Interval join without a many-to-many day/airport Cartesian product.
    combined = pd.factorize(pd.concat([groups, target], ignore_index=True))[0].astype("int64")
    stamp = combined[:len(groups)] * 1000000 + times
    center = combined[len(groups):] * 1000000 + issue
    order = stamp.argsort()
    start, stop = np.searchsorted(stamp[order], [center + low, center + high])
    count = stop - start
    row = np.repeat(np.arange(len(count)), count)
    pos = start[row] + np.arange(len(row)) - (count.cumsum()-count)[row]
    return row, order[pos], count


def signals(plan, schedule, lead):
    start = plan.start.to_numpy()
    issue = start - lead
    dst = plan.airline + "/" + plan.origin
    airport = schedule.airline + "/" + schedule.origin
    depot = schedule.airline + "/" + schedule.dest
    dep = schedule.start.to_numpy()
    arr = schedule.end.to_numpy()
    # Unobserved departures (including missing reports) remain pending. Never
    # use the final cancellation flag or the future extent of a delay.
    delay = schedule.dep_delay.fillna(np.inf).to_numpy()
    i, j, n = neighbors(airport, dst, dep, issue, -135, -15)
    observed = np.minimum(delay[j], issue[i] - dep[j])
    def sums(values):
        # i currently indexes either the outbound or inbound interval join.
        return np.bincount(i, values, minlength=len(start))

    result = dict(fleet_volume=n, fleet_late=(sums(observed >= 15)+.9)/(n+5),
                  fleet_backlog=(sums(delay[j] > issue[i]-dep[j])+.25)/(n+5),
                  fleet_delay=sums(np.clip(observed, 0, 120))/(n+3))
    i, j, n = neighbors(depot, dst, arr, start, -240, -14)
    # Departure on the destination clock; only its known delay or lower bound
    # can be used until the actual arrival has been observed.
    age = issue[i] - (arr[j] - np.maximum(schedule.duration.to_numpy()[j], 0))
    arrived = schedule.arr_delay.fillna(np.inf).to_numpy()[j]
    elapsed = issue[i] - arr[j]
    # Before scheduled departure, even a negative final delay may be in
    # the future. Only reveal it after the actual departure event.
    known_delay = np.where(delay[j] < age, delay[j], np.maximum(age, 0))
    estimate = np.where(arrived < elapsed, arrived, np.maximum(elapsed, known_delay))
    slack = start[i] - arr[j] - 30
    pressure = np.clip(estimate - slack, 0, 180)
    result.update(inbound_volume=n, inbound_late=(sums(estimate >= 15)+.9)/(n+5),
                  inbound_pressure=sums(pressure)/(n+2), inbound_tight=(sums(pressure > 0)+.25)/(n+5))
    # Use only the recurring flight number inferred from past rotations.
    match = schedule.fl_number.to_numpy()[j] == plan.in_number.to_numpy()[i]
    unique = match & (sums(match)[i] == 1)
    for name, values in [("link_confidence", plan.confidence.to_numpy()[i]),
                         ("turn_minutes", slack+30), ("incoming_delay", np.clip(estimate, 0, 240)),
                         ("turn_pressure", pressure), ("incoming_arrived", arrived < elapsed)]:
        result[name] = sums(np.where(unique, values, 0))
    return pd.DataFrame(result)


def prepare(root, period, target):
    previous = read_month(root, period-1)
    current = read_month(root, period)
    cutoff = period.start_time - pd.Timedelta(days=3)
    links = patterns(previous[previous.fl_date < cutoff])
    plan = target.merge(links, on=["airline", "origin", "dest", "fl_number"], how="left",
                        validate="many_to_one")
    plan["start"] = plan.fl_date.to_numpy(dtype="datetime64[D]").astype("int64")*1440 + minutes(plan.crs_dep_time.astype(int))
    context = pd.concat([previous[previous.fl_date >= cutoff], current], ignore_index=True)
    matched = plan.assign(crs_dep_time=plan.crs_dep_time.astype(int)).merge(
        current[KEY].drop_duplicates(), how="inner", on=KEY)
    if len(matched) < len(plan)*.95:
        raise ValueError(f"{period}: BTS schedule mismatch {len(matched)}/{len(plan)}")
    for lead in (120, 30, 0):
        result = signals(plan, context, lead)
        out = root / "features" / str(lead)
        out.mkdir(exist_ok=True, parents=True)
        frame = pd.concat([plan[KEY], result], axis=1)
        frame.to_parquet(out / f"{period}.parquet", index=False)
    print(period, len(current), len(plan), len(matched), int((result.link_confidence > 0).sum()), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("flight", type=Path, help="local copy of DWD flight Parquet")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--start", default="2019-01")
    parser.add_argument("--end", default="2023-08")
    args = parser.parse_args()
    source = pq.read_table(args.flight, columns=["airline_code" if c=="airline" else c for c in KEY])
    targets = source.to_pandas(date_as_object=False).rename(columns={"airline_code": "airline"})
    periods = targets.fl_date.dt.to_period("M")
    for month in pd.period_range(args.start, args.end, freq="M"):
        prepare(args.root, month, targets[periods == month])


if __name__ == "__main__":
    main()

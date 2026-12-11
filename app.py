import abc, bisect, csv, heapq, sqlite3, threading
from datetime import date

DB = "irrigation.db"
lock = threading.Lock()                      # guards the shared DB connection
conn = sqlite3.connect(DB, check_same_thread=False, isolation_level=None)
conn.execute("PRAGMA foreign_keys = ON")

# ---- 3NF schema: 5 tables ----
SCHEMA = """
CREATE TABLE IF NOT EXISTS Crops (
    crop_id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL,
    water_mm REAL NOT NULL CHECK (water_mm > 0));
CREATE TABLE IF NOT EXISTS Sources (
    source_id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL,
    litres_left INTEGER NOT NULL CHECK (litres_left >= 0));
CREATE TABLE IF NOT EXISTS Zones (
    zone_id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL,
    area_sqm REAL NOT NULL CHECK (area_sqm > 0),
    crop_id INTEGER NOT NULL REFERENCES Crops(crop_id));
CREATE TABLE IF NOT EXISTS Schedules (
    schedule_id INTEGER PRIMARY KEY,
    zone_id INTEGER NOT NULL REFERENCES Zones(zone_id),
    source_id INTEGER NOT NULL REFERENCES Sources(source_id),
    water_date TEXT NOT NULL, litres INTEGER NOT NULL,
    done INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS Rainfall (
    rain_id INTEGER PRIMARY KEY, rain_date TEXT NOT NULL,
    mm REAL NOT NULL CHECK (mm >= 0));
"""

SEED = """
INSERT OR IGNORE INTO Crops(name, water_mm) VALUES ('Rice', 12), ('Wheat', 5), ('Tomato', 4);
INSERT OR IGNORE INTO Sources(name, litres_left) VALUES ('Borewell', 50000), ('Rain Tank', 10000);
"""

# ---- OOP: interface + concrete class ----
class Reportable(abc.ABC):
    @abc.abstractmethod
    def describe(self) -> str: ...

class Zone(Reportable):
    def __init__(self, zone_id, name, area, crop, water_mm):
        self.zone_id, self.name, self.area = zone_id, name, area
        self.crop, self.water_mm = crop, water_mm

    def litres_needed(self):
        return round(self.area * self.water_mm)   # 1 mm over 1 sqm = 1 litre

    def describe(self):
        return f"[{self.zone_id}] {self.name}: {self.crop}, {self.area} sqm, needs {self.litres_needed()} L"

# ---- Helpers ----
def run(sql, args=()):
    with lock:
        return conn.execute(sql, args).fetchall()

def all_zones():
    rows = run("""SELECT z.zone_id, z.name, z.area_sqm, c.name, c.water_mm
                  FROM Zones z JOIN Crops c ON c.crop_id = z.crop_id""")
    return [Zone(*r) for r in rows]

def add_zone(name, area, crop):
    with lock:
        cur = conn.execute("""INSERT INTO Zones(name, area_sqm, crop_id)
                              SELECT ?, ?, crop_id FROM Crops WHERE name = ?""", (name, area, crop))
        if cur.rowcount == 0:
            raise ValueError(f"unknown crop '{crop}'")

def add_rain(mm):
    run("INSERT INTO Rainfall(rain_date, mm) VALUES (?, ?)", (date.today().isoformat(), mm))

def mark_done(schedule_id):
    run("UPDATE Schedules SET done = 1 WHERE schedule_id = ?", (schedule_id,))

# ---- TRANSACTION: plan watering (COMMIT or ROLLBACK) ----
def plan_watering(zone_id, source_id, water_date):
    with lock:
        try:
            conn.execute("BEGIN")
            row = conn.execute("""SELECT z.area_sqm * c.water_mm FROM Zones z
                                  JOIN Crops c ON c.crop_id = z.crop_id
                                  WHERE z.zone_id = ?""", (zone_id,)).fetchone()
            if row is None:
                raise ValueError("zone not found")
            litres = round(row[0])
            src = conn.execute("SELECT litres_left FROM Sources WHERE source_id = ?",
                               (source_id,)).fetchone()
            if src is None:
                raise ValueError("source not found")
            if src[0] < litres:
                raise ValueError(f"need {litres} L but only {src[0]} L left")
            conn.execute("UPDATE Sources SET litres_left = litres_left - ? WHERE source_id = ?",
                         (litres, source_id))
            conn.execute("""INSERT INTO Schedules(zone_id, source_id, water_date, litres)
                            VALUES (?, ?, ?, ?)""", (zone_id, source_id, water_date, litres))
            conn.execute("COMMIT")
            print(f"Committed: {litres} L scheduled for {water_date}.")
        except Exception as e:
            conn.execute("ROLLBACK")
            print("Rolled back:", e)

# ---- DATA STRUCTURE: min-heap of upcoming waterings ----
def next_waterings(n=3):
    heap = run("""SELECT s.water_date, z.name, s.litres FROM Schedules s
                  JOIN Zones z ON z.zone_id = s.zone_id WHERE s.done = 0""")
    heapq.heapify(heap)
    return [heapq.heappop(heap) for _ in range(min(n, len(heap)))]

# ---- ALGORITHM: sort + binary search ----
def find_zone(name):
    zones = sorted(all_zones(), key=lambda z: z.name.lower())   # O(n log n)
    keys = [z.name.lower() for z in zones]
    key = name.lower()
    i = bisect.bisect_left(keys, key)                            # O(log n)
    return zones[i] if i < len(keys) and keys[i] == key else None

# ---- 5 SQL reports with JOINs ----
QUERIES = [
    ("Watering plan", """SELECT s.water_date, z.name, c.name, src.name, s.litres
        FROM Schedules s
        JOIN Zones z ON z.zone_id = s.zone_id
        JOIN Crops c ON c.crop_id = z.crop_id
        JOIN Sources src ON src.source_id = s.source_id
        ORDER BY s.water_date"""),
    ("Litres per crop", """SELECT c.name, SUM(s.litres) FROM Crops c
        JOIN Zones z ON z.crop_id = c.crop_id
        JOIN Schedules s ON s.zone_id = z.zone_id
        GROUP BY c.name"""),
    ("Litres per source", """SELECT src.name, SUM(s.litres) FROM Sources src
        JOIN Schedules s ON s.source_id = src.source_id
        GROUP BY src.name"""),
    ("Zones not yet scheduled", """SELECT z.name, c.name FROM Zones z
        JOIN Crops c ON c.crop_id = z.crop_id
        LEFT JOIN Schedules s ON s.zone_id = z.zone_id
        WHERE s.schedule_id IS NULL"""),
    ("Zones and area per crop", """SELECT c.name, COUNT(z.zone_id), SUM(z.area_sqm) FROM Crops c
        LEFT JOIN Zones z ON z.crop_id = c.crop_id
        GROUP BY c.name"""),
]

# ---- FILE HANDLING ----
def import_zones(path):
    with open(path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    ok = 0
    for r in rows:
        try:
            add_zone(r["name"], float(r["area_sqm"]), r["crop"])
            ok += 1
        except Exception as e:
            print(f"Skipped {r['name']}: {e}")
    print(f"Imported {ok} of {len(rows)} zones.")

def export_schedules(path="schedules_export.csv"):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["date", "zone", "crop", "source", "litres"])
        w.writerows(run(QUERIES[0][1]))
    print("Exported to", path)

# ---- THREAD: background reminder ----
def reminder(stop):
    while not stop.wait(20):
        due = run("""SELECT COUNT(*) FROM Schedules
                     WHERE done = 0 AND water_date <= date('now')""")[0][0]
        if due:
            print(f"\n[Reminder] {due} watering(s) due!")

# ---- Menu ----
MENU = """
1 Add zone | 2 Add rainfall | 3 Plan watering (transaction)
4 Mark watering done | 5 Search zone | 6 Next waterings (heap)
7 Run 5 reports | 8 Import zones CSV | 9 Export schedule CSV | 0 Exit"""

def main():
    conn.executescript(SCHEMA)
    conn.executescript(SEED)
    stop = threading.Event()
    threading.Thread(target=reminder, args=(stop,), daemon=True).start()
    while True:
        print(MENU)
        choice = input("Choose: ").strip()
        try:
            if choice == "1":
                add_zone(input("Zone name: "), float(input("Area (sqm): ")), input("Crop: "))
            elif choice == "2":
                add_rain(float(input("Rain (mm): ")))
            elif choice == "3":
                d = input("Date YYYY-MM-DD (Enter = today): ").strip() or date.today().isoformat()
                plan_watering(int(input("Zone ID: ")), int(input("Source ID: ")), d)
            elif choice == "4":
                mark_done(int(input("Schedule ID: ")))
            elif choice == "5":
                z = find_zone(input("Exact zone name: "))
                print(z.describe() if z else "Not found.")
            elif choice == "6":
                for d, zone, litres in next_waterings():
                    print(f"{d}  {zone}  {litres} L")
            elif choice == "7":
                for title, sql in QUERIES:
                    print(f"\n-- {title} --")
                    for row in run(sql):
                        print(row)
            elif choice == "8":
                import_zones(input("CSV path: ").strip())
            elif choice == "9":
                export_schedules()
            elif choice == "0":
                stop.set()
                break
        except Exception as e:
            print("Error:", e)
    conn.close()

if __name__ == "__main__":
    main()
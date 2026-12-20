"""
Дубли в облаке по содержимому: файлы с одинаковыми размером и md5 — где бы они ни лежали и как бы ни назывались.
Облако читается одним списком (rclone lsjson -R --hash md5 --fast-list). Ярлыки Google Drive пропускаются (это ссылки,
места они не занимают), файлы без md5 (Google Документы, Таблицы…) и пустые — тоже. Ничего не меняет — только отчёт.

  dupes.py [ОБЛАКО:ПАПКА] [--exclude ПАПКА]… [--min-size РАЗМЕР]

ОБЛАКО:ПАПКА — по умолчанию «gdrive:» (весь Google Drive); --exclude — папка (путь от ОБЛАКО:ПАПКА), которую не
смотреть; --min-size — не считать файлы меньше этого (например 1M; по умолчанию все непустые). Отчёт —
~/yandexdl-cleanup/<время>_дубли.txt: сводка, папки, которые повторяют друг друга, где лежат файлы с копиями и все
группы одинаковых файлов (больше всего лишнего места вверху); рядом _дубли.tsv — то же построчно, для программ.
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from itertools import combinations

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cleanup  # noqa: E402
from cleanup import drive_limited  # noqa: E402
from compare import Fail, human, log  # noqa: E402

SHOW = 10
PAIR_MAX = 20          # группы, где копий больше, в «папки повторяют друг друга» не идут (это иконки и т. п.)


def plural(n, one, few, many):
    n10, n100 = n % 10, n % 100
    return one if n10 == 1 and n100 != 11 else few if 2 <= n10 <= 4 and not 12 <= n100 <= 14 else many


def parse_size(s):
    m = re.fullmatch(r"\s*(\d+(?:[.,]\d+)?)\s*([KMGTКМГТ]?)[BБ]?\s*", s.upper())
    if not m:
        raise argparse.ArgumentTypeError(f"не понял размер «{s}» — например 500K, 10M, 1G")
    k = "KMGT".find(m.group(2)) + 1 if m.group(2) in "KMGT" else "КМГТ".find(m.group(2)) + 1
    return int(float(m.group(1).replace(",", ".")) * 1024 ** (k if m.group(2) else 0))


def cloud_files(top, filters):
    """[(путь от top, размер, md5 или None)] — rclone lsjson пишет по объекту на строку: читаем потоком."""
    if not shutil.which("rclone"):
        raise Fail("не установлен rclone")
    with tempfile.TemporaryFile("w+") as err:
        p = subprocess.Popen(["rclone", "lsjson", "-R", "--files-only", "--fast-list", "--hash", "--hash-type", "md5",
                              "--no-mimetype", "--no-modtime", "--drive-skip-shortcuts", *filters, top],
                             stdout=subprocess.PIPE, stderr=err, text=True)
        out = []
        for line in p.stdout:
            line = line.strip().rstrip(",")
            if not line.startswith("{"):
                continue
            it = json.loads(line)
            h = {k.lower(): v for k, v in (it.get("Hashes") or {}).items()}.get("md5")
            out.append((it["Path"], it.get("Size"), h.lower() if isinstance(h, str) and len(h) == 32 else None))
        if p.wait():
            err.seek(0)
            raise Fail(f"rclone lsjson {top}: {err.read().strip()[-300:]}")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("top", nargs="?", default="gdrive:", help="облако или папка в нём (по умолчанию весь gdrive:)")
    ap.add_argument("--exclude", action="append", default=[], metavar="ПАПКА", help="путь от ОБЛАКО:ПАПКА")
    ap.add_argument("--min-size", type=parse_size, default=1, metavar="РАЗМЕР", help="файлы меньше — не считать")
    a = ap.parse_args()
    try:
        top = a.top if ":" in a.top else a.top + ":"
        filters = []
        for x in a.exclude:
            filters += ["--exclude", "/" + cleanup.glob_escape(x.strip("/")) + "/**"]
        limited = drive_limited(top)
        if limited:
            limited += " Дубли среди таких файлов этот отчёт не покажет."
            print(limited, flush=True)
        log(f"читаю список файлов {top} с md5 — на сотнях тысяч файлов это несколько минут …")
        files = cloud_files(top, filters)
        nomd5 = sum(1 for _, s, h in files if not h and (s or 0) > 0)
        empty = sum(1 for _, s, _ in files if not s or s <= 0)
        small = sum(1 for _, s, h in files if h and s and 0 < s < a.min_size)
        groups = defaultdict(list)
        for path, size, md5 in files:
            if md5 and size and size >= a.min_size:
                groups[(size, md5)].append(path)
        dup = sorted(((s, h, sorted(ps)) for (s, h), ps in groups.items() if len(ps) > 1),
                     key=lambda g: (-g[0] * (len(g[2]) - 1), g[2][0]))
        extra = sum(len(ps) - 1 for _, _, ps in dup)
        waste = sum(s * (len(ps) - 1) for s, _, ps in dup)
        total = sum(s for _, s, _ in files if s and s > 0)
        log(f"прочитано файлов: {len(files)}")

        # папки, которые повторяют друг друга: сколько общих файлов у каждой пары папок
        count = defaultdict(int)
        for path, _, _ in files:
            count[path.rpartition("/")[0]] += 1
        # (x, y) → [файлов группы в x, в y, байт общего]; (x, x) → [лишних копий в x, 0, их байт]
        pairs = defaultdict(lambda: [0, 0, 0])
        for s, _, ps in dup:
            if len(ps) > PAIR_MAX:
                continue
            c = defaultdict(int)
            for p in ps:
                c[p.rpartition("/")[0]] += 1
            for d, k in c.items():
                if k > 1:
                    pairs[(d, d)][0] += k - 1
                    pairs[(d, d)][2] += s * (k - 1)
            for x, y in combinations(sorted(c), 2):
                v = pairs[(x, y)]
                v[0], v[1], v[2] = v[0] + c[x], v[1] + c[y], v[2] + s
        pairs = sorted(pairs.items(), key=lambda kv: -kv[1][2])
        # где лежат файлы, у которых есть копии, — по папкам двух верхних уровней
        where = defaultdict(lambda: [0, 0])
        for s, _, ps in dup:
            for p in ps:
                k = "/".join(p.split("/")[:2]) if p.count("/") >= 2 else (p.rpartition("/")[0] or "(в корне)")
                where[k][0] += 1
                where[k][1] += s
        where = sorted(where.items(), key=lambda kv: -kv[1][1])

        name = lambda d: d or "(в корне)"         # noqa: E731

        def pair_line(xy, v):
            (x, y), (fx, fy, b) = xy, v
            if x == y:
                return f"{human(b):>9}  {name(x)} — в самой папке лишних копий: {fx}"
            same = " — папки одинаковые" if fx == count[x] and fy == count[y] else \
                f" — вся «{name(x).rsplit('/', 1)[-1]}» есть во второй" if fx == count[x] else \
                f" — вся «{name(y).rsplit('/', 1)[-1]}» есть в первой" if fy == count[y] else ""
            return (f"{human(b):>9}  {name(x)} ({fx} из {count[x]} файлов)\n"
                    f"{'':11}⇄ {name(y)} ({fy} из {count[y]}){same}")

        def group_head(s, h, ps):
            return (f"{len(ps)} {plural(len(ps), 'копия', 'копии', 'копий')} по {human(s)} — лишнего "
                    f"{human(s * (len(ps) - 1))} (md5 {h})")

        summary = (f"Облако: {top}" + (f", кроме {', '.join(a.exclude)}" if a.exclude else "") + "\n"
                   f"Файлов: {len(files)} ({human(total)}); не сравнивались: без md5 (Google Документы и т. п.) "
                   f"{nomd5}, пустые {empty}" + (f", меньше {human(a.min_size)} {small}" if a.min_size > 1 else "")
                   + f"\nГрупп одинаковых файлов: {len(dup)}; лишних копий: {extra}; лишнего места: {human(waste)} "
                   "(если в каждой группе оставить одну копию)" + (f"\n\n{limited}" if limited else ""))
        print("\n" + summary)
        if not dup:
            print("\nДублей по содержимому нет.")
            return 0
        print("\nПапки, которые повторяют друг друга (сколько общего; больше всего вверху):")
        for kv in pairs[:SHOW]:
            print(pair_line(*kv))
        print("\nСамые большие группы:")
        for s, h, ps in dup[:SHOW]:
            print("  " + group_head(s, h, ps))
            for p in ps[:4]:
                print(f"      {p}")
            if len(ps) > 4:
                print(f"      … и ещё {len(ps) - 4}")

        os.makedirs(cleanup.REPORT_DIR, exist_ok=True)
        stamp = time.strftime("%Y-%m-%d_%H%M%S")
        report = os.path.join(cleanup.REPORT_DIR, f"{stamp}_дубли.txt")
        with open(report, "w", encoding="utf-8") as f:
            f.write(summary + "\n\n== Папки, которые повторяют друг друга (сколько общего; больше всего вверху)\n")
            f.write("".join(pair_line(*kv) + "\n" for kv in pairs) + "\n")
            f.write("== Где лежат файлы, у которых есть копии (все копии; по папкам двух верхних уровней)\n")
            f.write("".join(f"{n:7d} файлов  {human(b):>9}  {k}\n" for k, (n, b) in where) + "\n")
            f.write("== Все группы одинаковых файлов (больше всего лишнего места вверху)\n")
            for s, h, ps in dup:
                f.write("## " + group_head(s, h, ps) + "\n" + "".join(f"   {p}\n" for p in ps))
        tsv = os.path.join(cleanup.REPORT_DIR, f"{stamp}_дубли.tsv")
        with open(tsv, "w", encoding="utf-8") as f:
            f.write("группа\tразмер\tmd5\tпуть\n")
            for i, (s, h, ps) in enumerate(dup, 1):
                f.write("".join(f"{i}\t{s}\t{h}\t{p}\n" for p in ps))
        print(f"\nВесь список: {report}\n(построчно, для программ: {tsv})")
        return 0
    except Fail as e:
        print(f"Ошибка: {e}", flush=True)
        return 3


if __name__ == "__main__":
    sys.exit(main())

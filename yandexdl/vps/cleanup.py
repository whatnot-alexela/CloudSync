"""
Чистка Яндекс Диска: убрать с него то, что уже целым лежит в облаке. Файл удаляется, только если в облаке, куда его
перенёс fetch, лежит файл того же размера и с тем же md5, что у оригинала на Яндексе (md5 Яндекс помнит с загрузки
файла, поэтому совпадение значит: в облаке байт в байт оригинал). Повреждённые, не скачанные, не найденные в облаке и
файлы без md5 остаются на Яндексе.

  cleanup.py ПАПКА --rclone ОБЛАКО [--yandex YANDEX:] [--exclude ПАПКА]… [--anywhere] [--delete [--rmdirs]]

ПАПКА — как у fetch («/» — весь Диск); ОБЛАКО — то же, что в --rclone у fetch; YANDEX — remote rclone типа yandex,
подключённый к этому же Диску (по умолчанию «yandex:», см. README). Без --delete — только проверка и отчёт.
С --delete файлы уходят в Корзину Яндекса: оттуда их можно вернуть, а место освобождается, когда Корзину очистят.
С --anywhere такой же файл (тот же размер и md5) ищется по всей папке в облаке, а не только по тому же пути: в облаке
файлы перекладывали. В списке удалённого у таких указано, где в облаке лежит копия.
"""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compare  # noqa: E402
import public  # noqa: E402
from compare import Fail, human, log, remote_join, rclone  # noqa: E402

REPORT_DIR = os.path.expanduser(os.environ.get("YDISK_CLEANUP_DIR", "~/yandexdl-cleanup"))
EXAMPLES = 10
PROGRESS_EVERY = 30   # сек


def glob_escape(s):
    return re.sub(r"([\\*?\[\]{}])", r"\\\1", s)


def remote_type(name):
    for line in rclone("listremotes", "--long").splitlines():
        n, _, t = line.partition(":")
        if n.strip() == name:
            return t.strip()
    return None


FULL_SCOPES = {"drive", "drive.readonly", "drive.metadata.readonly"}   # с ними rclone видит весь Google Drive


def drive_limited(top):
    """Если top — Google Drive, подключённый с ограниченным доступом (scope drive.file / drive.appfolder), rclone видит
    в нём только то, что загрузил сам: текст предупреждения. Иначе (или если не понять) — None."""
    name = top.split(":", 1)[0]
    try:
        r = subprocess.run(["rclone", "config", "dump"], capture_output=True, text=True, timeout=60,
                           stdin=subprocess.DEVNULL)
        conf = json.loads(r.stdout or "{}").get(name) or {}
    except (OSError, ValueError, AttributeError, subprocess.SubprocessError):
        return None
    if not isinstance(conf, dict) or conf.get("type") != "drive":
        return None
    scopes = {s.strip() for s in str(conf.get("scope") or "").split(",") if s.strip()}
    if not scopes or scopes & FULL_SCOPES:                # пусто — по умолчанию полный доступ
        return None
    return (f"Внимание: у подключения «{name}:» доступ «{', '.join(sorted(scopes))}» — rclone видит в Google Drive "
            f"только то, что загрузил сам. Файлы и папки, залитые через браузер или другими программами, для него не "
            f"существуют. Полный доступ: rclone config → e → {name} → scope = drive и войти в Google заново "
            f"(README, «Доступ rclone к Google Drive»).")


def listing(top, filters, fast=False, dirs=None):
    """{путь от top: [(размер, md5 или None), …]} — одним вызовом rclone lsjson. dirs (множество) — туда же
    сложить пути папок."""
    out = rclone("lsjson", "-R", *([] if dirs is not None else ["--files-only"]), "--hash", "--hash-type", "md5",
                 "--no-mimetype", "--no-modtime", *(["--fast-list"] if fast else []), *filters, top)
    res = {}
    for it in json.loads(out or "[]"):
        if it.get("IsDir"):
            if dirs is not None:
                dirs.add(it["Path"])
            continue
        h = {k.lower(): v for k, v in (it.get("Hashes") or {}).items()}.get("md5")
        res.setdefault(it["Path"], []).append((it.get("Size"), h.lower() if isinstance(h, str) and len(h) == 32 else None))
    return res


def empty_dirs(dirs, files, scope, excl):
    """Верхние из папок (пути от scope), где не осталось ни одного файла: rclone rmdirs такой папки убирает и всё пустое
    внутри неё. Папку, внутри которой лежит исключённая, не трогаем — rmdirs не смотрит на фильтры."""
    busy = set()
    for f in files:
        d = f.rpartition("/")[0]
        while d and d not in busy:
            busy.add(d)
            d = d.rpartition("/")[0]
    empty = {d for d in dirs if d not in busy}
    tops = [d for d in empty if d.rpartition("/")[0] not in empty]
    return sorted(d for d in tops if not any(x.startswith(f"{scope}/{d}/") for x in excl))


def remove_dirs(ytop, tops):
    """rclone rmdirs каждой папки (в Корзину). Возвращает (убранные, ошибки)."""
    env = dict(os.environ, RCLONE_YANDEX_HARD_DELETE="false")
    done, errors, t = [], [], time.time()
    for d in tops:
        r = subprocess.run(["rclone", "rmdirs", remote_join(ytop, d)], capture_output=True, text=True, env=env)
        (done.append(d) if r.returncode == 0 else errors.append(f"{d}: {(r.stderr or '').strip()[-200:]}"))
        if time.time() - t > PROGRESS_EVERY:
            t = time.time()
            log(f"убрано пустых папок {len(done)} из {len(tops)}" + (f", ошибок {len(errors)}" if errors else ""))
    return done, errors


def by_folder(items, depth=2):
    """[(папка до depth уровней, (файлов, байт))] — больше всего места вверху."""
    c = {}
    for rel, s in items:
        parts = rel.split("/")
        k = "/".join(parts[:min(depth, len(parts) - 1)])
        n, b = c.get(k, (0, 0))
        c[k] = (n + 1, b + (s or 0))
    return sorted(c.items(), key=lambda kv: -kv[1][1])


def delete(ytop, files, log_path):
    """Удалить files (пути от ytop) в Корзину Яндекса. Возвращает (удалённые, ошибки)."""
    lst = log_path + ".список"
    with open(lst, "w", encoding="utf-8") as f:
        f.write("\n".join(files) + "\n")
    env = dict(os.environ, RCLONE_YANDEX_HARD_DELETE="false")      # в Корзину, а не насовсем — как бы ни был настроен remote
    p = subprocess.Popen(["rclone", "delete", ytop, "--files-from-raw", lst, "-v", "--stats", "0",
                          "--checkers", "4", "--transfers", "4", "--retries", "3"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env=env)
    done, errors, t = [], [], time.time()
    with open(log_path, "w", encoding="utf-8") as lf:
        for line in p.stderr:
            lf.write(line)
            m = re.search(r" INFO  : (.*): Deleted\s*$", line)
            if m:
                done.append(m.group(1))
            elif " ERROR " in line:
                errors.append(line.strip())
            if time.time() - t > PROGRESS_EVERY:
                t = time.time()
                log(f"удалено {len(done)} из {len(files)}" + (f", ошибок {len(errors)}" if errors else ""))
    p.wait()
    os.remove(lst)
    if p.returncode and not done and not errors:
        raise Fail(f"rclone delete завершился с кодом {p.returncode} — подробности в {log_path}")
    return done, errors


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("target", help="папка Диска («/» — весь)")
    ap.add_argument("--rclone", required=True, metavar="ОБЛАКО:ПАПКА", help="куда эту папку переносил fetch")
    ap.add_argument("--yandex", default="yandex:", metavar="REMOTE:", help="remote rclone с этим Яндекс Диском")
    ap.add_argument("--exclude", action="append", default=[], metavar="ПАПКА")
    ap.add_argument("--delete", action="store_true", help="удалить с Яндекса (в Корзину) то, что в облаке целое")
    ap.add_argument("--rmdirs", action="store_true", help="с --delete: убрать и папки, где не осталось ни одного файла")
    ap.add_argument("--anywhere", action="store_true",
                    help="такой же файл (размер и md5) искать по всей папке в облаке, а не только по тому же пути")
    a = ap.parse_args()
    try:
        if public.parse_link(a.target):
            raise Fail("это общая ссылка: она не на твоём Диске, удалять там нечего — нужна папка своего Диска")
        yname, cname = a.yandex.split(":", 1)[0], a.rclone.split(":", 1)[0]
        ybase = a.yandex if ":" in a.yandex else a.yandex + ":"
        if yname == cname:
            raise Fail(f"--yandex и --rclone — одно и то же облако «{cname}:»; --yandex — это Яндекс Диск")
        t = remote_type(yname)
        if t is None:
            raise Fail(f"в rclone нет «{yname}:» — сначала подключи к rclone Яндекс Диск (README, «Чистка Яндекс Диска»)")
        if t != "yandex" and not os.environ.get("YDISK_CLEANUP_ANY_REMOTE"):
            raise Fail(f"«{yname}:» в rclone — не Яндекс Диск (тип {t})")

        db = sqlite3.connect(compare.DB, timeout=60)
        scope = "/disk" if a.target.strip().strip("/") in ("", "disk") else compare.disk_folder(db, a.target)
        excl = [compare.disk_folder(db, x) for x in a.exclude]
        rows = [(p, f.split("/", 1)[1], note, sz) for p, f, note, sz in db.execute(
            "SELECT path, fl_file, fl_note, COALESCE(fl_bytes, size) FROM files WHERE kind='file' AND fl_status='done' "
            "AND fl_file LIKE 'Диск/%' "
            "AND substr(path, 1, length(?))=?", (scope + "/", scope + "/"))
            if not any(p == x or p.startswith(x + "/") for x in excl)]
        title = (scope[len("/disk/"):] if scope != "/disk" else "/ (весь Диск)") + (
            ", кроме " + ", ".join(f"«{x[len('/disk/'):]}»" for x in excl) if excl else "")
        print(f"Папка: {title}", flush=True)
        limited = drive_limited(a.rclone) if a.anywhere else None
        if limited:
            limited += (" Копию в таких папках --anywhere не найдёт: файл будет числиться «нет в облаке» и останется "
                        "на Яндексе (лишнего не удалит).")
            print("\n" + limited + "\n", flush=True)

        # облако — от его папки, соответствующей scope (как в verify); Яндекс — от самой scope
        depth = 0 if scope == "/disk" else scope.count("/") - 1
        # в облаке путь папки — как его записала программа (по первому её файлу); файлов нет — как на Диске
        base = "/".join(rows[0][1].split("/")[:depth]) if rows else scope[len("/disk/"):] if depth else ""
        ctop = remote_join(a.rclone, base) if base else a.rclone
        yrel_scope = scope[len("/disk"):].strip("/")
        ytop = remote_join(ybase, yrel_scope) if yrel_scope else ybase
        filters = []
        for x in excl:
            if x.startswith(scope + "/"):
                filters += ["--exclude", "/" + glob_escape(x[len(scope) + 1:]) + "/**"]
        log(f"читаю список файлов на Яндексе ({ytop}) …")
        ydirs = set()
        ylist = listing(ytop, filters, dirs=ydirs)
        log(f"читаю облако ({ctop}) …")
        clist = listing(ctop, filters, fast=True)

        # с --anywhere: где в облаке лежит файл с таким размером и md5 (любой путь под ctop)
        anywhere = {}
        if a.anywhere:
            for crel, vs in clist.items():
                for s_, h in vs:
                    if h:
                        anywhere.setdefault((s_, h), crel)
        elsewhere = {}                                       # путь на Яндексе → где в облаке его копия (другой путь)

        def found(yrel, ysize, ymd5):
            c = anywhere.get((ysize, ymd5)) if ymd5 else None
            if c:
                elsewhere[yrel] = c
            return bool(c)

        ok, known = [], set()
        keep = {k: [] for k in ("damaged", "differ", "nocloud", "nomd5")}
        gone = []
        for path, tail, note, dbsize in rows:
            yrel = path[len(scope) + 1:]
            crel = tail[len(base) + 1:] if base else tail
            known.add(yrel)
            if yrel not in ylist:
                gone.append((yrel, dbsize))                  # по этому пути на Яндексе его нет
                continue
            ysize, ymd5 = ylist[yrel][0]
            cs = clist.get(crel)
            if cs and ymd5 and any(s == ysize and h == ymd5 for s, h in cs):
                ok.append((yrel, ysize))
            elif found(yrel, ysize, ymd5):                   # --anywhere: такой же файл лежит в облаке в другом месте
                ok.append((yrel, ysize))
            elif not cs:
                keep["nocloud"].append((yrel, ysize))
            elif not ymd5 or all(h is None for _, h in cs):
                keep["nomd5"].append((yrel, ysize))
            else:
                keep["damaged" if (note or "").startswith("повреждён") else "differ"].append((yrel, ysize))
        other = [(p, v[0][0]) for p, v in ylist.items() if p not in known]
        # Не через программу (скачан другим способом, или программа о нём не знает), но в облаке по тому же пути лежит
        # файл того же размера и с тем же md5, что у оригинала, — его тоже можно удалить.
        same = [(p, sz) for p, sz in other
                if ylist[p][0][1] and (any(s == sz and h == ylist[p][0][1] for s, h in clist.get(p, ()))
                                       or found(p, sz, ylist[p][0][1]))]
        if same:
            ok += same
            other = [x for x in other if x not in set(same)]
        size = lambda xs: human(sum(s or 0 for _, s in xs))     # noqa: E731

        def disk_path(rel):
            return f"{yrel_scope}/{rel}" if yrel_scope else rel

        print(f"\nНа Яндексе в этой папке файлов: {len(ylist)} ({size([(p, v[0][0]) for p, v in ylist.items()])})")
        print(f"\nМОЖНО УДАЛИТЬ — в облаке лежат целыми (размер и md5 как у оригинала): {len(ok)} файлов, {size(ok)}"
              + (f"\n  (из них {len(same)}, {size(same)} — не через программу: в облаке "
                 f"{'' if a.anywhere else 'по тому же пути '}такой же файл)" if same else "")
              + (f"\n  (из них {len(elsewhere)}, {size([(r, s_) for r, s_ in ok if r in elsewhere])} — "
                 "такой же файл лежит в облаке в другой папке)" if elsewhere else ""))
        print("Остаются на Яндексе:")
        labels = [("damaged", "повреждены (в облаке с дырами)"),
                  ("differ", "в облаке не такие, как оригинал (другой md5 или размер)"),
                  ("nocloud", f"не нашлись в облаке ({ctop})"),
                  ("nomd5", "нет md5, не проверить"),
                  ("other", "программа их не скачивала (не скачаны, пропущены или новые)")]
        groups = dict(keep, other=other)
        for k, text in labels:
            print(f"  {len(groups[k]):7d}  {text}" + (f", {size(groups[k])}" if groups[k] else ""))
        if gone:
            print(f"(ещё {len(gone)} файлов, {size(gone)}: по базе скачаны, но на Яндексе по этому пути их нет — "
                  "удалены там или переложены/переименованы)")
        for xs, text in ((other, "Не скачанные программой"), (gone, "По базе скачаны, но на Яндексе по этому пути нет")):
            if xs:
                print(f"\n{text} — по папкам (больше всего места вверху):")
                for k, (n, b) in by_folder(xs)[:EXAMPLES]:
                    print(f"  {n:7d} файлов  {human(b):>9}  {disk_path(k) if k else '(прямо в папке)'}")
        for k, text in labels[1:3]:
            if groups[k]:
                print(f"\n{text[0].upper() + text[1:]}, например:")
                for rel, _ in groups[k][:EXAMPLES]:
                    print(f"    {disk_path(rel)}")

        os.makedirs(REPORT_DIR, exist_ok=True)
        stamp = time.strftime("%Y-%m-%d_%H%M%S")
        report = os.path.join(REPORT_DIR, f"{stamp}_проверка.txt")
        with open(report, "w", encoding="utf-8") as f:
            f.write(f"Папка: {title}\nОблако: {ctop}\n" + (f"{limited}\n" if limited else "") + "\n")
            for k, text in [("ok", "МОЖНО УДАЛИТЬ — в облаке целые"),
                            ("same", "  из них не через программу (в облаке по тому же пути такой же файл)")] + labels:
                xs = ok if k == "ok" else same if k == "same" else groups[k]
                f.write(f"== {text}: {len(xs)}\n" + "".join(f"{disk_path(r)}\n" for r, _ in sorted(xs)) + "\n")
            if elsewhere:
                f.write(f"== можно удалить: копия в облаке в другой папке (путь на Яндексе  →  в облаке): "
                        f"{len(elsewhere)}\n" + "".join(f"{disk_path(r)}  →  {c}\n" for r, c in sorted(elsewhere.items()))
                        + "\n")
            f.write(f"== по базе скачаны, но на Яндексе по этому пути нет: {len(gone)}\n"
                    + "".join(f"{disk_path(r)}\n" for r, _ in sorted(gone)) + "\n")
            for xs, text in ((other, "не скачанные программой"), (gone, "по базе скачаны, но на Яндексе нет")):
                f.write(f"== {text} — по папкам\n" + "".join(
                    f"{n:7d} файлов  {human(b):>9}  {disk_path(k) if k else '(прямо в папке)'}\n"
                    for k, (n, b) in by_folder(xs)) + "\n")
        print(f"\nВсе списки: {report}")

        excl_args = "".join(f' --exclude "{x[len("/disk/"):]}"' for x in excl)
        target = "/" if scope == "/disk" else scope[len("/disk/"):]
        yarg = "" if a.yandex in ("yandex", "yandex:") else f" --yandex {a.yandex}"
        cmd = f'yandexdl cleanup "{target}"{excl_args} --rclone {a.rclone}{yarg}{" --anywhere" if a.anywhere else ""} --delete'
        if not a.delete:
            if ok:
                print(f"\nУдалить эти {len(ok)} файлов с Яндекса (в Корзину) — та же команда с --delete:\n  {cmd}")
            else:
                print("Файлов для удаления нет.")
            empty = empty_dirs(ydirs, set(ylist) - {r for r, _ in ok}, scope, excl)
            if empty:
                print(f"Папок, где {'после этого ' if ok else ''}не останется ни одного файла: {len(empty)} — "
                      f"убрать и их: {cmd} --rmdirs")
            return 0
        rc, done = 0, []
        if not ok:
            print("Файлов для удаления нет.")
        else:
            rc, done = delete_files(ok, ytop, ctop, stamp, disk_path, size, elsewhere)
        if a.rmdirs:
            tops = empty_dirs(ydirs, set(ylist) - set(done), scope, excl)
            if tops:
                log(f"убираю папки, где не осталось ни одного файла: {len(tops)} (вместе с пустыми внутри) …")
                gone_dirs, errs = remove_dirs(ytop, tops)
                print(f"Убрано пустых папок (в Корзину): {len(gone_dirs)}" + (
                    f"; не убралось {len(errs)}, например:\n    " + "\n    ".join(errs[:3]) if errs else ""))
                rc = rc or (1 if errs else 0)
            else:
                print("Пустых папок нет.")
        return rc
    except Fail as e:
        print(f"Ошибка: {e}", flush=True)
        return 3


def delete_files(ok, ytop, ctop, stamp, disk_path, size, elsewhere=None):
    """Удалить файлы ok с Яндекса и записать список удалённого. Возвращает (код, удалённые)."""
    log(f"удаляю с Яндекса в Корзину {len(ok)} файлов ({size(ok)}) …")
    rlog = os.path.join(REPORT_DIR, f"{stamp}_удаление.log")
    done, errors = delete(ytop, [r for r, _ in ok], rlog)
    sizes = dict(ok)
    removed = os.path.join(REPORT_DIR, f"{stamp}_удалено.txt")
    with open(removed, "w", encoding="utf-8") as f:
        f.write(f"Удалено с Яндекс Диска в Корзину {time.strftime('%Y-%m-%d %H:%M')}: файлы, которые целыми "
                f"(md5 как у оригинала) лежат в {ctop}" + (" (у переложенных там — где лежит копия)" if elsewhere else "")
                + "\n\n" + "".join(f"{disk_path(r)}" + (f"  →  {elsewhere[r]}" if elsewhere and r in elsewhere else "")
                                   + "\n" for r in sorted(done)))
    cloud_copy = remote_join(ctop, f"_удалено_с_Яндекса_{stamp}.txt")
    try:
        rclone("copyto", removed, cloud_copy)
    except Fail as e:
        cloud_copy = None
        log(f"список удалённого в облако не положился: {e}")
    print(f"\nУдалено с Яндекса (в Корзину): {len(done)} файлов, {human(sum(sizes.get(r) or 0 for r in done))}")
    if len(done) < len(ok):
        print(f"Не удалилось: {len(ok) - len(done)} — повтори ту же команду (лишнего она не тронет). "
              f"Ошибки — в {rlog}")
        for e in errors[:5]:
            print(f"    {e[-200:]}")
    print(f"Список удалённого: {removed}" + (f" и в облаке: {cloud_copy}" if cloud_copy else ""))
    print("Корзина Яндекса занимает место на Диске, пока её не очистят. Когда убедишься, что в облаке всё есть, "
          "очисти её на disk.yandex.ru (Корзина → Очистить корзину).")
    return (0 if len(done) == len(ok) else 1), done


if __name__ == "__main__":
    sys.exit(main())

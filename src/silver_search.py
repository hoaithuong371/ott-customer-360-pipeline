"""Silver layer cho log_search: làm sạch event và gộp burst.

Chạy từ thư mục gốc repo:  python src/silver_search.py
"""
import os
from pathlib import Path

import duckdb
import os
import shutil
from pathlib import Path

# ── Biểu thức SQL dùng chung ─────────────────────────────────────────
ARABIC = "٠١٢٣٤٥٦٧٨٩"
PERSIAN = "۰۱۲۳۴۵۶۷۸۹"
BENGALI = "০১২৩৪৫৬৭৮৯"
TO_ASCII = f"translate(datetime, '{ARABIC + PERSIAN + BENGALI}', '{'0123456789' * 3}')"
TS_CLEAN = f"replace(replace(upper({TO_ASCII}), ' SA', ' AM'), ' CH', ' PM')"
TS_PARSE = f"try_strptime({TS_CLEAN}, ['%Y-%m-%d %H:%M:%S.%f', '%Y-%m-%d %I:%M:%S.%f %p'])"

KW_NORM = "regexp_replace(trim(lower(nfc_normalize(keyword))), '\\s+', ' ', 'g')"
KW_KEY = (
    "regexp_replace("
    "replace(strip_accents(keyword_norm), 'đ', 'd'), "
    "'[[:punct:]\\s]', '', 'g')"
)

UI_NOISE = ["timkiembanggiongnoi"]
BURST_GAP = "INTERVAL 120 SECOND"
USER_ORDER = "PARTITION BY user_id, month ORDER BY event_ts NULLS LAST, eventID"
EXPECTED_MONTHS = ["202206", "202207"]

# (nhãn in ra, tên view) — thứ tự các bước lọc
STAGES = [
    ("raw", "v_raw"),
    ("drop anonymous", "v_logged"),
    ("drop empty keyword", "v_nonempty"),
    ("drop UI noise", "v_no_noise"),
    ("drop exact duplicates", "v_clean"),
    ("merge bursts", "v_bursts"),
]


def build_views(con: duckdb.DuckDBPyConnection, data_dir: Path) -> None:
    """Tạo chuỗi view [1] → [2]. View chỉ là query đặt tên, chưa tính gì."""
    glob = str(data_dir / "raw" / "log_search" / "*" / "*.parquet")
    noise = ", ".join(f"'{k}'" for k in UI_NOISE)

    # [1] Đọc raw + lấy ngày từ tên folder
    con.execute(f"""
        CREATE OR REPLACE VIEW v_raw AS
        SELECT *, regexp_extract(filename, '(\\d{{8}})/[^/]+$', 1) AS folder_date
        FROM read_parquet('{glob}', filename = true)
    """)

    # [2a] Bỏ user ẩn danh
    con.execute("""
        CREATE OR REPLACE VIEW v_logged AS
        SELECT * FROM v_raw WHERE user_id IS NOT NULL
    """)

    # [2b] Chuẩn hoá keyword, bỏ keyword rỗng
    con.execute(f"""
        CREATE OR REPLACE VIEW v_nonempty AS
        SELECT * FROM (
            SELECT *, {KW_NORM} AS keyword_norm, {KW_KEY} AS keyword_key
            FROM v_logged
        )
        WHERE coalesce(keyword_key, '') <> ''
    """)

    # [2a] Bỏ text giao diện
    con.execute(f"""
        CREATE OR REPLACE VIEW v_no_noise AS
        SELECT * FROM v_nonempty WHERE keyword_key NOT IN ({noise})
    """)

    # [2b] DISTINCT bản sao + [2c] parse event_ts
    con.execute(f"""
        CREATE OR REPLACE VIEW v_clean AS
        WITH dedup AS (
            SELECT DISTINCT eventID, datetime, user_id, keyword, category,
                            folder_date, keyword_norm, keyword_key
            FROM v_no_noise
        ),
        parsed AS (
            SELECT *,
                   strptime(folder_date, '%Y%m%d')::DATE AS event_date,
                   {TS_PARSE}                            AS ts_raw
            FROM dedup
        )
        SELECT user_id,
               left(folder_date, 6) AS month,
               event_date,
               CASE WHEN abs(date_diff('day', event_date, ts_raw::DATE)) <= 1
                    THEN ts_raw END AS event_ts,
               keyword_key,
               keyword_norm,
               keyword,
               category AS search_event,
               eventID
        FROM parsed
    """)
    
        # [3] Đánh cờ new_burst
    con.execute(f"""
        CREATE OR REPLACE VIEW v_flagged AS
        WITH ordered AS (
            SELECT *,
                   lag(event_ts)    OVER ({USER_ORDER}) AS prev_ts,
                   lag(keyword_key) OVER ({USER_ORDER}) AS prev_key
            FROM v_clean
        )
        SELECT *,
               CASE WHEN prev_ts IS NULL
                      OR event_ts IS NULL
                      OR event_ts - prev_ts > {BURST_GAP}
                      OR NOT (contains(keyword_key, prev_key)
                              OR contains(prev_key, keyword_key))
                    THEN 1 ELSE 0 END AS new_burst
        FROM ordered
    """)

    # [4a] Đánh số burst: cộng dồn new_burst
    con.execute(f"""
        CREATE OR REPLACE VIEW v_numbered AS
        SELECT *,
               SUM(new_burst) OVER ({USER_ORDER} ROWS UNBOUNDED PRECEDING) AS burst_id
        FROM v_flagged
    """)

    # [4b] Mỗi burst giữ 1 dòng: keyword dài nhất, hoà thì mới nhất
    con.execute("""
        CREATE OR REPLACE VIEW v_bursts AS
        SELECT user_id, month, event_date, event_ts,
               keyword_key, keyword_norm, keyword,
               search_event,
               COUNT(*) OVER (PARTITION BY user_id, month, burst_id) AS n_events_merged,
               eventID
        FROM v_numbered
        QUALIFY row_number() OVER (
                    PARTITION BY user_id, month, burst_id
                    ORDER BY length(keyword_key) DESC,
                             event_ts DESC NULLS LAST,
                             eventID DESC
                ) = 1
    """)


def assert_raw(con: duckdb.DuckDBPyConnection) -> None:
    """Dừng ngay nếu nguồn có action lạ."""
    bad = con.execute(
        "SELECT COUNT(*) FROM v_raw WHERE action IS DISTINCT FROM 'search'"
    ).fetchall()[0][0]
    if bad:
        raise ValueError(f"{bad:,} rows have action != 'search'")


def log_counts(con: duckdb.DuckDBPyConnection) -> list[tuple[str, int]]:
    """In số dòng sau mỗi bước lọc, trả về để notebook dùng lại."""
    result, prev = [], None
    for label, view in STAGES:
        n = con.execute(f"SELECT COUNT(*) FROM {view}").fetchall()[0][0]
        removed = "" if prev is None else f"-{prev - n:,}"
        print(f"{label:<24}{n:>12,}{removed:>12}")
        result.append((label, n))
        prev = n

    n_null_ts = con.execute(
        "SELECT COUNT(*) FROM v_clean WHERE event_ts IS NULL"
    ).fetchall()[0][0]
    print(f"{'(event_ts NULL)':<24}{n_null_ts:>12,}")
    return result

def write_silver(con: duckdb.DuckDBPyConnection, data_dir: Path) -> Path:
    """[5] Xoá bản cũ rồi ghi v_bursts ra parquet, chia thư mục theo tháng."""
    out_dir = data_dir / "silver" / "search"
    if out_dir.exists():
        shutil.rmtree(out_dir)

    con.execute(f"""
        COPY (
            SELECT * FROM v_bursts
            ORDER BY user_id, month, event_ts NULLS LAST, eventID
        )
        TO '{out_dir}' (FORMAT parquet, PARTITION_BY (month))
    """)
    return out_dir


def check_silver(con: duckdb.DuckDBPyConnection, out_dir: Path, expected_rows: int) -> None:
    """[6] Đọc lại file vừa ghi, sai điều kiện nào thì dừng."""
    n, n_null_user, n_empty_key, months = con.execute(f"""
        SELECT COUNT(*),
               COUNT_IF(user_id IS NULL),
               COUNT_IF(coalesce(keyword_key, '') = ''),
               list(DISTINCT month ORDER BY month)
        FROM read_parquet('{out_dir}/*/*.parquet',
                          hive_partitioning = true,
                          hive_types_autocast = false)
    """).fetchone()

    problems = []
    if n != expected_rows:
        problems.append(f"row count {n:,} != expected {expected_rows:,}")
    if n_null_user:
        problems.append(f"{n_null_user:,} rows with NULL user_id")
    if n_empty_key:
        problems.append(f"{n_empty_key:,} rows with empty keyword_key")
    if months != EXPECTED_MONTHS:
        problems.append(f"months {months} != {EXPECTED_MONTHS}")

    if problems:
        raise ValueError("Silver check failed:\n- " + "\n- ".join(problems))
    print(f"Silver OK: {n:,} rows, months {months}")


def main() -> None:
    data_dir = Path(os.getenv("DATA_DIR", "data"))
    con = duckdb.connect()
    build_views(con, data_dir)
    assert_raw(con)
    counts = log_counts(con)
    out_dir = write_silver(con, data_dir)
    check_silver(con, out_dir, expected_rows=counts[-1][1])


if __name__ == "__main__":
    main()
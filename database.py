# database.py
import sqlite3
import os
import logging
import time
import threading
from datetime import datetime, timezone, timedelta
from contextlib import contextmanager

logger = logging.getLogger(__name__)

# --- 配置数据库文件路径 ---
DATA_DIR = "/app/data"
DATABASE_FILENAME = "subscriptions.db"
DATABASE_FILE = os.path.join(DATA_DIR, DATABASE_FILENAME)

_db_lock = threading.RLock()

# --- 自定义 SQLite datetime 适配器和转换器 ---
def adapt_datetime(dt):
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    elif dt.tzinfo != timezone.utc:
        dt = dt.astimezone(timezone.utc)
    return dt.isoformat()

def convert_datetime(val_bytes):
    if not val_bytes:
        return None
    dt_str = val_bytes.decode('utf-8')
    try:
        try:
            dt = datetime.fromisoformat(dt_str)
        except ValueError:
            dt_str_iso = dt_str.replace(" ", "T")
            dt = datetime.fromisoformat(dt_str_iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        elif dt.tzinfo != timezone.utc:
            dt = dt.astimezone(timezone.utc)
        return dt
    except ValueError:
        logger.warning(f"无法解析时间戳字符串 '{dt_str}'，返回原字符串。")
        return dt_str

sqlite3.register_adapter(datetime, adapt_datetime)
sqlite3.register_converter("timestamp", convert_datetime)

def _retry_on_locked(func, max_retries=5, base_delay=0.2):
    for attempt in range(max_retries):
        try:
            return func()
        except sqlite3.OperationalError as e:
            if "database is locked" in str(e).lower() and attempt < max_retries - 1:
                delay = base_delay * (2 ** attempt)
                logger.warning(f"数据库锁定，第 {attempt + 1}/{max_retries-1} 次重试，等待 {delay:.2f} 秒...")
                time.sleep(delay)
                continue
            else:
                logger.error(f"数据库操作失败: {e}")
                raise
        except Exception as e:
            logger.error(f"执行数据库操作时发生错误: {e}")
            raise
    raise sqlite3.OperationalError("数据库在多次重试后仍然锁定")

@contextmanager
def get_db_connection(timeout_seconds=30):
    db_dir = os.path.dirname(DATABASE_FILE)
    if not os.path.exists(db_dir):
        try:
            os.makedirs(db_dir)
            logger.info(f"数据库目录 {db_dir} 已创建。")
        except OSError as e:
            logger.error(f"创建数据库目录 {db_dir} 失败: {e}")
            raise

    conn = None
    try:
        def _create_connection():
            nonlocal conn
            conn = sqlite3.connect(
                DATABASE_FILE,
                timeout=timeout_seconds,
                detect_types=sqlite3.PARSE_DECLTYPES | sqlite3.PARSE_COLNAMES
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            conn.execute("PRAGMA busy_timeout=30000;")
            return conn

        conn = _retry_on_locked(_create_connection)
        yield conn

    except sqlite3.Error as e:
        logger.error(f"连接或操作数据库 {DATABASE_FILE} 时出错: {e}")
        if conn:
            try:
                conn.rollback()
            except Exception as rb_err:
                logger.error(f"数据库回滚失败: {rb_err}")
        raise
    finally:
        if conn:
            try:
                conn.close()
            except Exception as e:
                logger.error(f"关闭数据库连接时出错: {e}")


# ==================== 初始化 ====================

def _add_column_if_not_exists(conn, table_name, column_name, column_type):
    cursor = conn.execute(f"PRAGMA table_info({table_name})")
    columns = [row['name'] for row in cursor.fetchall()]
    if column_name not in columns:
        try:
            conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_type}")
            logger.info(f"已向表 '{table_name}' 添加列 '{column_name} {column_type}'。")
        except sqlite3.OperationalError as e:
            logger.warning(f"尝试向表 '{table_name}' 添加列 '{column_name}' 时发生错误: {e}")

def _migrate_to_shared_sources(conn):
    """将 industry_sources 数据迁移到 rss_sources + industry_rss_map"""
    try:
        old_count = conn.execute("SELECT COUNT(*) FROM industry_sources").fetchone()[0]
    except sqlite3.OperationalError:
        return

    new_count = conn.execute("SELECT COUNT(*) FROM rss_sources").fetchone()[0]
    if old_count == 0 or new_count > 0:
        return  # 无需迁移或已迁移

    logger.info(f"开始迁移 RSS 源数据: {old_count} 条记录...")
    old_sources = conn.execute("SELECT * FROM industry_sources").fetchall()

    url_to_new_id = {}
    old_id_to_new_id = {}

    for src in old_sources:
        url = src['url']
        if url not in url_to_new_id:
            cursor = conn.execute(
                """INSERT INTO rss_sources (name, url, fetch_interval_minutes, is_active, created_at, last_fetched_at)
                   VALUES (?, ?, 0, ?, ?, ?)""",
                (src['name'], url, src['is_active'], src['created_at'], src['last_fetched_at'])
            )
            url_to_new_id[url] = cursor.lastrowid
        old_id_to_new_id[src['id']] = url_to_new_id[url]

        conn.execute(
            "INSERT OR IGNORE INTO industry_rss_map (industry_id, source_id) VALUES (?, ?)",
            (src['industry_id'], url_to_new_id[url])
        )

    # 使用临时映射表安全更新 news_items.source_id（避免 ID 冲突）
    if old_id_to_new_id:
        conn.execute("CREATE TEMP TABLE _id_map (old_id INTEGER, new_id INTEGER)")
        for old_id, new_id in old_id_to_new_id.items():
            conn.execute("INSERT INTO _id_map VALUES (?, ?)", (old_id, new_id))
        conn.execute("""
            UPDATE news_items SET source_id = (
                SELECT new_id FROM _id_map WHERE _id_map.old_id = news_items.source_id
            ) WHERE source_id IN (SELECT old_id FROM _id_map)
        """)
        conn.execute("DROP TABLE _id_map")

    # 重建 news_items 表以修正 FK 引用到 rss_sources
    conn.execute('''
        CREATE TABLE news_items_new (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_id INTEGER NOT NULL,
            title TEXT NOT NULL,
            link TEXT NOT NULL UNIQUE,
            content TEXT,
            published_at TIMESTAMP,
            fetched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (source_id) REFERENCES rss_sources(id) ON DELETE CASCADE
        )
    ''')
    conn.execute('''
        INSERT INTO news_items_new (id, source_id, title, link, content, published_at, fetched_at)
        SELECT id, source_id, title, link, content, published_at, fetched_at FROM news_items
    ''')
    conn.execute("DROP TABLE news_items")
    conn.execute("ALTER TABLE news_items_new RENAME TO news_items")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_news_items_source_id ON news_items(source_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_news_items_fetched_at ON news_items(fetched_at)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_news_items_link ON news_items(link)")

    logger.info(f"RSS 源数据迁移完成: {len(url_to_new_id)} 个唯一源, {len(old_sources)} 条映射。")


def init_db():
    logger.info(f"正在初始化数据库: {DATABASE_FILE}")
    db_dir = os.path.dirname(DATABASE_FILE)
    if not os.path.exists(db_dir):
        try:
            os.makedirs(db_dir)
            logger.info(f"数据库目录 {db_dir} 已创建 (在 init_db 中)。")
        except OSError as e:
            logger.error(f"创建数据库目录 {db_dir} 失败 (在 init_db 中): {e}")
            return

    with _db_lock:
        conn = None
        try:
            conn = sqlite3.connect(DATABASE_FILE, timeout=30, detect_types=sqlite3.PARSE_DECLTYPES | sqlite3.PARSE_COLNAMES)
            conn.row_factory = sqlite3.Row

            try:
                conn.execute("PRAGMA journal_mode=WAL;")
            except sqlite3.Error as wal_err:
                logger.warning(f"设置 WAL mode 时出错: {wal_err}")

            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA foreign_keys=OFF;")  # 迁移期间关闭 FK
            conn.execute("PRAGMA busy_timeout=30000;")

            # --- industries 表 ---
            conn.execute('''
                CREATE TABLE IF NOT EXISTS industries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL UNIQUE,
                    bark_key TEXT NOT NULL,
                    cron_expression TEXT NOT NULL DEFAULT '0 9 * * 1-5',
                    gemini_prompt TEXT,
                    lookback_hours INTEGER NOT NULL DEFAULT 24,
                    is_active BOOLEAN NOT NULL DEFAULT 1,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_analysis_at TIMESTAMP,
                    last_signal TEXT
                )
            ''')

            # --- industry_sources 表 (旧表，保留用于迁移) ---
            conn.execute('''
                CREATE TABLE IF NOT EXISTS industry_sources (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    industry_id INTEGER NOT NULL,
                    name TEXT NOT NULL,
                    url TEXT NOT NULL,
                    is_active BOOLEAN NOT NULL DEFAULT 1,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_fetched_at TIMESTAMP,
                    FOREIGN KEY (industry_id) REFERENCES industries(id) ON DELETE CASCADE,
                    UNIQUE(industry_id, url)
                )
            ''')

            # --- rss_sources 表 (独立 RSS 源) ---
            conn.execute('''
                CREATE TABLE IF NOT EXISTS rss_sources (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    url TEXT NOT NULL UNIQUE,
                    fetch_interval_minutes INTEGER DEFAULT 0,
                    is_active BOOLEAN NOT NULL DEFAULT 1,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_fetched_at TIMESTAMP
                )
            ''')
            conn.execute("CREATE INDEX IF NOT EXISTS idx_rss_sources_url ON rss_sources(url);")

            # --- industry_rss_map 表 (行业与 RSS 源的多对多映射) ---
            conn.execute('''
                CREATE TABLE IF NOT EXISTS industry_rss_map (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    industry_id INTEGER NOT NULL,
                    source_id INTEGER NOT NULL,
                    FOREIGN KEY (industry_id) REFERENCES industries(id) ON DELETE CASCADE,
                    FOREIGN KEY (source_id) REFERENCES rss_sources(id) ON DELETE CASCADE,
                    UNIQUE(industry_id, source_id)
                )
            ''')
            conn.execute("CREATE INDEX IF NOT EXISTS idx_industry_rss_map_industry ON industry_rss_map(industry_id);")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_industry_rss_map_source ON industry_rss_map(source_id);")

            # --- news_items 表 (FK 指向 rss_sources) ---
            conn.execute('''
                CREATE TABLE IF NOT EXISTS news_items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_id INTEGER NOT NULL,
                    title TEXT NOT NULL,
                    link TEXT NOT NULL UNIQUE,
                    content TEXT,
                    published_at TIMESTAMP,
                    fetched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (source_id) REFERENCES rss_sources(id) ON DELETE CASCADE
                )
            ''')
            conn.execute("CREATE INDEX IF NOT EXISTS idx_news_items_source_id ON news_items(source_id);")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_news_items_fetched_at ON news_items(fetched_at);")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_news_items_link ON news_items(link);")

            # --- analysis_results 表 ---
            conn.execute('''
                CREATE TABLE IF NOT EXISTS analysis_results (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    industry_id INTEGER NOT NULL,
                    signal TEXT,
                    confidence INTEGER,
                    sentiment_score REAL,
                    analysis_text TEXT NOT NULL,
                    news_count INTEGER,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (industry_id) REFERENCES industries(id) ON DELETE CASCADE
                )
            ''')
            conn.execute("CREATE INDEX IF NOT EXISTS idx_analysis_results_industry_id ON analysis_results(industry_id);")

            # --- gemini_config 表 ---
            conn.execute('''
                CREATE TABLE IF NOT EXISTS gemini_config (
                    id INTEGER PRIMARY KEY,
                    api_key TEXT,
                    gemini_api_key TEXT,
                    openai_api_key TEXT,
                    model TEXT DEFAULT 'gemini-2.5-flash',
                    use_google_search BOOLEAN NOT NULL DEFAULT 1,
                    provider TEXT NOT NULL DEFAULT 'gemini',
                    openai_base_url TEXT,
                    request_timeout INTEGER NOT NULL DEFAULT 60
                )
            ''')
            conn.execute('''
                INSERT OR IGNORE INTO gemini_config (id, model, use_google_search)
                VALUES (1, 'gemini-2.5-flash', 1)
            ''')

            # --- mqtt_config 表 ---
            conn.execute('''
                CREATE TABLE IF NOT EXISTS mqtt_config (
                    id INTEGER PRIMARY KEY,
                    enabled BOOLEAN NOT NULL DEFAULT 0,
                    host TEXT,
                    port INTEGER,
                    topic TEXT,
                    username TEXT,
                    password TEXT
                )
            ''')
            conn.execute('''
                INSERT OR IGNORE INTO mqtt_config (id, enabled, port)
                VALUES (1, 0, 1883)
            ''')

            # --- 列迁移 ---
            _add_column_if_not_exists(conn, 'industries', 'filter_keywords', 'TEXT')
            _add_column_if_not_exists(conn, 'gemini_config', 'provider', "TEXT NOT NULL DEFAULT 'gemini'")
            _add_column_if_not_exists(conn, 'gemini_config', 'openai_base_url', 'TEXT')
            _add_column_if_not_exists(conn, 'gemini_config', 'request_timeout', 'INTEGER NOT NULL DEFAULT 60')
            _add_column_if_not_exists(conn, 'gemini_config', 'gemini_api_key', 'TEXT')
            _add_column_if_not_exists(conn, 'gemini_config', 'openai_api_key', 'TEXT')

            conn.execute('''
                UPDATE gemini_config
                SET gemini_api_key = CASE
                        WHEN provider != 'openai_compatible'
                             AND COALESCE(gemini_api_key, '') = ''
                        THEN api_key
                        ELSE gemini_api_key
                    END,
                    openai_api_key = CASE
                        WHEN provider = 'openai_compatible'
                             AND COALESCE(openai_api_key, '') = ''
                        THEN api_key
                        ELSE openai_api_key
                    END
                WHERE id = 1
            ''')

            # --- 数据迁移: industry_sources → rss_sources + industry_rss_map ---
            _migrate_to_shared_sources(conn)

            conn.execute("PRAGMA foreign_keys=ON;")
            conn.commit()
            logger.info(f"数据库 {DATABASE_FILE} 初始化完成。")

        except sqlite3.Error as e:
            logger.error(f"初始化数据库 {DATABASE_FILE} 失败: {e}", exc_info=True)
            if conn:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            if conn:
                conn.close()


# ==================== Industry CRUD ====================

def add_industry(name, bark_key, cron_expression='0 9 * * 1-5', gemini_prompt=None, lookback_hours=24,
                  filter_keywords=None):
    try:
        with get_db_connection() as conn:
            cursor = conn.execute(
                """INSERT INTO industries (name, bark_key, cron_expression, gemini_prompt, lookback_hours,
                   filter_keywords, is_active, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, 1, ?)""",
                (name, bark_key, cron_expression, gemini_prompt, lookback_hours,
                 filter_keywords, datetime.now(timezone.utc))
            )
            conn.commit()
            return cursor.lastrowid
    except sqlite3.IntegrityError:
        logger.warning(f"尝试添加已存在的行业: {name}")
        return None
    except sqlite3.Error as e:
        logger.error(f"添加行业 {name} 时发生数据库错误: {e}")
        return None

def get_all_industries():
    try:
        with get_db_connection() as conn:
            industries = conn.execute("SELECT * FROM industries ORDER BY created_at DESC").fetchall()
            return industries
    except sqlite3.Error as e:
        logger.error(f"获取所有行业时发生数据库错误: {e}")
        return []

def get_industry_by_id(industry_id):
    try:
        with get_db_connection() as conn:
            industry = conn.execute("SELECT * FROM industries WHERE id = ?", (industry_id,)).fetchone()
            return industry
    except sqlite3.Error as e:
        logger.error(f"获取行业 ID {industry_id} 时发生数据库错误: {e}")
        return None

def update_industry(industry_id, name, bark_key, cron_expression, gemini_prompt, lookback_hours,
                     filter_keywords=None):
    """返回 (success: bool, error_msg: str|None)"""
    try:
        with get_db_connection() as conn:
            cursor = conn.execute(
                """UPDATE industries
                   SET name = ?, bark_key = ?, cron_expression = ?, gemini_prompt = ?, lookback_hours = ?,
                       filter_keywords = ?
                   WHERE id = ?""",
                (name, bark_key, cron_expression, gemini_prompt, lookback_hours,
                 filter_keywords, industry_id)
            )
            conn.commit()
            if cursor.rowcount == 0:
                logger.warning(f"更新行业失败: ID {industry_id} 不存在。")
                return False, f"行业 ID {industry_id} 不存在"
            return True, None
    except sqlite3.IntegrityError as e:
        logger.warning(f"更新行业失败 (IntegrityError): 名称 '{name}' 可能已被使用。详情: {e}")
        return False, f"名称 '{name}' 可能已被其他行业使用"
    except sqlite3.Error as e:
        logger.error(f"更新行业 {industry_id} 时发生数据库错误: {e}", exc_info=True)
        return False, f"数据库错误: {e}"

def delete_industry(industry_id):
    with _db_lock:
        try:
            with get_db_connection() as conn:
                existing = conn.execute("SELECT name FROM industries WHERE id = ?", (industry_id,)).fetchone()
                if not existing:
                    logger.warning(f"尝试删除不存在的行业 ID: {industry_id}")
                    return False
                conn.execute("DELETE FROM industries WHERE id = ?", (industry_id,))
                conn.commit()
                logger.info(f"已删除行业 ID: {industry_id} (名称: {existing['name']})")
                return True
        except sqlite3.Error as e:
            logger.error(f"删除行业 {industry_id} 时发生数据库错误: {e}")
            return False

def toggle_industry_active(industry_id):
    try:
        with get_db_connection() as conn:
            row = conn.execute("SELECT is_active FROM industries WHERE id = ?", (industry_id,)).fetchone()
            if row:
                new_status = not row['is_active']
                conn.execute("UPDATE industries SET is_active = ? WHERE id = ?", (new_status, industry_id))
                conn.commit()
                return new_status
            return None
    except sqlite3.Error as e:
        logger.error(f"切换行业 {industry_id} 状态时发生数据库错误: {e}")
        return None

def update_industry_last_analysis(industry_id, signal=None):
    try:
        with get_db_connection() as conn:
            conn.execute(
                "UPDATE industries SET last_analysis_at = ?, last_signal = ? WHERE id = ?",
                (datetime.now(timezone.utc), signal, industry_id)
            )
            conn.commit()
    except sqlite3.Error as e:
        logger.error(f"更新行业 {industry_id} 的上次分析时间时发生数据库错误: {e}")


# ==================== RSS Sources CRUD (独立 RSS 源) ====================

def add_rss_source(name, url, fetch_interval_minutes=0):
    try:
        with get_db_connection() as conn:
            cursor = conn.execute(
                """INSERT INTO rss_sources (name, url, fetch_interval_minutes, is_active, created_at)
                   VALUES (?, ?, ?, 1, ?)""",
                (name, url, fetch_interval_minutes, datetime.now(timezone.utc))
            )
            conn.commit()
            return cursor.lastrowid
    except sqlite3.IntegrityError:
        logger.warning(f"尝试添加已存在的 RSS 源 URL: {url}")
        return None
    except sqlite3.Error as e:
        logger.error(f"添加 RSS 源时发生数据库错误: {e}")
        return None

def get_all_rss_sources():
    try:
        with get_db_connection() as conn:
            sources = conn.execute("SELECT * FROM rss_sources ORDER BY name").fetchall()
            return sources
    except sqlite3.Error as e:
        logger.error(f"获取所有 RSS 源时发生数据库错误: {e}")
        return []

def get_rss_source_by_id(source_id):
    try:
        with get_db_connection() as conn:
            source = conn.execute("SELECT * FROM rss_sources WHERE id = ?", (source_id,)).fetchone()
            return source
    except sqlite3.Error as e:
        logger.error(f"获取 RSS 源 ID {source_id} 时发生数据库错误: {e}")
        return None

def update_rss_source(source_id, name, url, fetch_interval_minutes=0):
    """返回 (success: bool, error_msg: str|None)"""
    try:
        with get_db_connection() as conn:
            cursor = conn.execute(
                """UPDATE rss_sources SET name = ?, url = ?, fetch_interval_minutes = ? WHERE id = ?""",
                (name, url, fetch_interval_minutes, source_id)
            )
            conn.commit()
            if cursor.rowcount == 0:
                return False, f"RSS 源 ID {source_id} 不存在"
            return True, None
    except sqlite3.IntegrityError:
        return False, f"URL '{url}' 已被其他 RSS 源使用"
    except sqlite3.Error as e:
        logger.error(f"更新 RSS 源 {source_id} 时发生数据库错误: {e}")
        return False, f"数据库错误: {e}"

def delete_rss_source(source_id):
    try:
        with get_db_connection() as conn:
            result = conn.execute("DELETE FROM rss_sources WHERE id = ?", (source_id,))
            conn.commit()
            return result.rowcount > 0
    except sqlite3.Error as e:
        logger.error(f"删除 RSS 源 {source_id} 时发生数据库错误: {e}")
        return False

def toggle_rss_source_active(source_id):
    try:
        with get_db_connection() as conn:
            row = conn.execute("SELECT is_active FROM rss_sources WHERE id = ?", (source_id,)).fetchone()
            if row:
                new_status = not row['is_active']
                conn.execute("UPDATE rss_sources SET is_active = ? WHERE id = ?", (new_status, source_id))
                conn.commit()
                return new_status
            return None
    except sqlite3.Error as e:
        logger.error(f"切换 RSS 源 {source_id} 状态时发生数据库错误: {e}")
        return None

def update_source_last_fetched(source_id):
    try:
        with get_db_connection() as conn:
            conn.execute(
                "UPDATE rss_sources SET last_fetched_at = ? WHERE id = ?",
                (datetime.now(timezone.utc), source_id)
            )
            conn.commit()
    except sqlite3.Error as e:
        logger.error(f"更新 RSS 源 {source_id} 的上次抓取时间时发生数据库错误: {e}")


# ==================== Industry ↔ RSS Source 映射 ====================

def get_rss_sources_for_industry(industry_id):
    """获取行业关联的所有 RSS 源"""
    try:
        with get_db_connection() as conn:
            sources = conn.execute(
                """SELECT rs.* FROM rss_sources rs
                   JOIN industry_rss_map m ON m.source_id = rs.id
                   WHERE m.industry_id = ?
                   ORDER BY rs.name""",
                (industry_id,)
            ).fetchall()
            return sources
    except sqlite3.Error as e:
        logger.error(f"获取行业 {industry_id} 关联的 RSS 源时发生数据库错误: {e}")
        return []

def get_selected_source_ids_for_industry(industry_id):
    """获取行业关联的 RSS 源 ID 列表"""
    try:
        with get_db_connection() as conn:
            rows = conn.execute(
                "SELECT source_id FROM industry_rss_map WHERE industry_id = ?",
                (industry_id,)
            ).fetchall()
            return [row['source_id'] for row in rows]
    except sqlite3.Error as e:
        logger.error(f"获取行业 {industry_id} 的源 ID 列表时发生数据库错误: {e}")
        return []

def set_industry_sources(industry_id, source_ids):
    """替换行业的所有 RSS 源映射"""
    try:
        with get_db_connection() as conn:
            conn.execute("DELETE FROM industry_rss_map WHERE industry_id = ?", (industry_id,))
            for sid in source_ids:
                conn.execute(
                    "INSERT OR IGNORE INTO industry_rss_map (industry_id, source_id) VALUES (?, ?)",
                    (industry_id, sid)
                )
            conn.commit()
            return True
    except sqlite3.Error as e:
        logger.error(f"设置行业 {industry_id} 的 RSS 源映射时发生数据库错误: {e}")
        return False


# ==================== News Items CRUD ====================

def insert_news_item(source_id, title, link, content=None, published_at=None):
    try:
        with get_db_connection() as conn:
            cursor = conn.execute(
                """INSERT OR IGNORE INTO news_items (source_id, title, link, content, published_at, fetched_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (source_id, title, link, content, published_at, datetime.now(timezone.utc))
            )
            conn.commit()
            return cursor.lastrowid if cursor.rowcount > 0 else None
    except sqlite3.Error as e:
        logger.error(f"插入新闻条目时发生数据库错误: {e}")
        return None

def get_news_for_industry(industry_id, lookback_hours=24):
    try:
        with get_db_connection() as conn:
            cutoff_time = datetime.now(timezone.utc) - timedelta(hours=lookback_hours)
            items = conn.execute(
                """SELECT n.*, rs.name AS source_name
                   FROM news_items n
                   JOIN rss_sources rs ON n.source_id = rs.id
                   JOIN industry_rss_map m ON m.source_id = rs.id
                   WHERE m.industry_id = ? AND n.fetched_at >= ?
                   ORDER BY n.fetched_at DESC""",
                (industry_id, cutoff_time)
            ).fetchall()
            return items
    except sqlite3.Error as e:
        logger.error(f"获取行业 {industry_id} 的新闻时发生数据库错误: {e}")
        return []

def get_news_for_industry_paged(industry_id, page=1, per_page=50, keyword_filter=None):
    """分页查询行业新闻，可选关键词过滤。返回 (items, total_count)。"""
    try:
        with get_db_connection() as conn:
            base_query = """FROM news_items n
                           JOIN rss_sources rs ON n.source_id = rs.id
                           JOIN industry_rss_map m ON m.source_id = rs.id
                           WHERE m.industry_id = ?"""
            params = [industry_id]

            if keyword_filter:
                keywords = [kw.strip() for kw in keyword_filter.split(',') if kw.strip()]
                if keywords:
                    keyword_clauses = []
                    for kw in keywords:
                        keyword_clauses.append("(LOWER(n.title) LIKE ? OR LOWER(COALESCE(n.content, '')) LIKE ?)")
                        params.append(f"%{kw.lower()}%")
                        params.append(f"%{kw.lower()}%")
                    base_query += " AND (" + " OR ".join(keyword_clauses) + ")"

            count_row = conn.execute(f"SELECT COUNT(*) AS cnt {base_query}", params).fetchone()
            total_count = count_row['cnt'] if count_row else 0

            offset = (page - 1) * per_page
            select_params = list(params) + [per_page, offset]
            items = conn.execute(
                f"""SELECT n.*, rs.name AS source_name {base_query}
                    ORDER BY n.fetched_at DESC LIMIT ? OFFSET ?""",
                select_params
            ).fetchall()

            return items, total_count
    except sqlite3.Error as e:
        logger.error(f"分页获取行业 {industry_id} 的新闻时发生数据库错误: {e}")
        return [], 0

def get_source_news_paged(source_id, page=1, per_page=50):
    """分页查询单个 RSS 源的新闻条目。返回 (items, total_count)。"""
    try:
        with get_db_connection() as conn:
            count_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM news_items WHERE source_id = ?", (source_id,)
            ).fetchone()
            total_count = count_row['cnt'] if count_row else 0

            offset = (page - 1) * per_page
            items = conn.execute(
                """SELECT n.*, rs.name AS source_name
                   FROM news_items n
                   JOIN rss_sources rs ON n.source_id = rs.id
                   WHERE n.source_id = ?
                   ORDER BY n.fetched_at DESC LIMIT ? OFFSET ?""",
                (source_id, per_page, offset)
            ).fetchall()

            return items, total_count
    except sqlite3.Error as e:
        logger.error(f"分页获取 RSS 源 {source_id} 的新闻时发生数据库错误: {e}")
        return [], 0

def cleanup_old_news_items(days=30):
    try:
        with get_db_connection() as conn:
            cutoff_time = datetime.now(timezone.utc) - timedelta(days=days)
            result = conn.execute("DELETE FROM news_items WHERE fetched_at < ?", (cutoff_time,))
            conn.commit()
            deleted_count = result.rowcount
            logger.info(f"清理了 {deleted_count} 条超过 {days} 天的 news_items 记录。")
            return deleted_count
    except sqlite3.Error as e:
        logger.error(f"清理旧 news_items 记录时发生数据库错误: {e}")
        return 0


# ==================== Analysis Results CRUD ====================

def save_analysis_result(industry_id, analysis_text, signal=None, confidence=None, sentiment_score=None, news_count=None):
    try:
        with get_db_connection() as conn:
            cursor = conn.execute(
                """INSERT INTO analysis_results (industry_id, signal, confidence, sentiment_score, analysis_text, news_count, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (industry_id, signal, confidence, sentiment_score, analysis_text, news_count, datetime.now(timezone.utc))
            )
            conn.commit()
            return cursor.lastrowid
    except sqlite3.Error as e:
        logger.error(f"保存行业 {industry_id} 的分析结果时发生数据库错误: {e}")
        return None

def get_analysis_history(industry_id, limit=50):
    try:
        with get_db_connection() as conn:
            results = conn.execute(
                """SELECT * FROM analysis_results
                   WHERE industry_id = ?
                   ORDER BY created_at DESC
                   LIMIT ?""",
                (industry_id, limit)
            ).fetchall()
            return results
    except sqlite3.Error as e:
        logger.error(f"获取行业 {industry_id} 的分析历史时发生数据库错误: {e}")
        return []

def get_latest_analysis(industry_id):
    try:
        with get_db_connection() as conn:
            result = conn.execute(
                """SELECT * FROM analysis_results
                   WHERE industry_id = ?
                   ORDER BY created_at DESC
                   LIMIT 1""",
                (industry_id,)
            ).fetchone()
            return result
    except sqlite3.Error as e:
        logger.error(f"获取行业 {industry_id} 的最新分析时发生数据库错误: {e}")
        return None

def get_analysis_by_id(analysis_id):
    try:
        with get_db_connection() as conn:
            result = conn.execute(
                """SELECT a.*, i.name AS industry_name
                   FROM analysis_results a
                   JOIN industries i ON a.industry_id = i.id
                   WHERE a.id = ?""",
                (analysis_id,)
            ).fetchone()
            return result
    except sqlite3.Error as e:
        logger.error(f"获取分析结果 {analysis_id} 时发生数据库错误: {e}")
        return None


# ==================== Gemini Config CRUD ====================

def get_gemini_config():
    try:
        with get_db_connection() as conn:
            config = conn.execute("SELECT * FROM gemini_config WHERE id = 1").fetchone()
            if not config:
                return None

            config_data = dict(config)
            provider = config_data.get('provider') or 'gemini'
            gemini_api_key = config_data.get('gemini_api_key')
            openai_api_key = config_data.get('openai_api_key')
            legacy_api_key = config_data.get('api_key')

            if provider == 'openai_compatible':
                if not openai_api_key:
                    openai_api_key = legacy_api_key
                    config_data['openai_api_key'] = openai_api_key
                config_data['api_key'] = openai_api_key
            else:
                if not gemini_api_key:
                    gemini_api_key = legacy_api_key
                    config_data['gemini_api_key'] = gemini_api_key
                config_data['api_key'] = gemini_api_key

            return config_data
    except sqlite3.Error as e:
        logger.error(f"获取 AI 分析配置时发生数据库错误: {e}")
        return None

def save_gemini_config(api_key, model, use_google_search, provider='gemini', openai_base_url=None, request_timeout=60):
    try:
        with get_db_connection() as conn:
            existing = conn.execute("SELECT * FROM gemini_config WHERE id = 1").fetchone()
            gemini_api_key = existing['gemini_api_key'] if existing and 'gemini_api_key' in existing.keys() else None
            openai_api_key = existing['openai_api_key'] if existing and 'openai_api_key' in existing.keys() else None

            if provider == 'openai_compatible':
                openai_api_key = api_key
            else:
                gemini_api_key = api_key

            conn.execute(
                """UPDATE gemini_config
                   SET api_key = ?, gemini_api_key = ?, openai_api_key = ?, model = ?, use_google_search = ?, provider = ?, openai_base_url = ?, request_timeout = ?
                   WHERE id = 1""",
                (api_key, gemini_api_key, openai_api_key, model, use_google_search, provider, openai_base_url, request_timeout)
            )
            conn.commit()
            return True
    except sqlite3.Error as e:
        logger.error(f"保存 AI 分析配置时发生数据库错误: {e}")
        return False


# ==================== MQTT Config CRUD (保留) ====================

def get_mqtt_config():
    try:
        with get_db_connection() as conn:
            config = conn.execute("SELECT * FROM mqtt_config WHERE id = 1").fetchone()
            return config
    except sqlite3.Error as e:
        logger.error(f"获取 MQTT 配置时发生数据库错误: {e}")
        return None

def save_mqtt_config(enabled, host, port, topic, username, password):
    try:
        with get_db_connection() as conn:
            conn.execute(
                """UPDATE mqtt_config SET
                   enabled = ?, host = ?, port = ?, topic = ?, username = ?, password = ?
                   WHERE id = 1""",
                (enabled, host, port, topic, username, password)
            )
            conn.commit()
            return True
    except sqlite3.Error as e:
        logger.error(f"保存 MQTT 配置时发生数据库错误: {e}")
        return False


# ==================== Helper: 获取行业 RSS 源数量 ====================

def get_source_count_for_industry(industry_id):
    try:
        with get_db_connection() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM industry_rss_map WHERE industry_id = ?",
                (industry_id,)
            ).fetchone()
            return row['cnt'] if row else 0
    except sqlite3.Error as e:
        logger.error(f"获取行业 {industry_id} 的 RSS 源数量时发生数据库错误: {e}")
        return 0

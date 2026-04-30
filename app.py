# app.py
import os
import re
import sqlite3
import logging
import gc
import hashlib
import json
from datetime import datetime, timezone, timedelta
import feedparser
import requests
import aiohttp
import asyncio
from flask import Flask, render_template, request, redirect, url_for, flash
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.cron import CronTrigger
from apscheduler.jobstores.base import JobLookupError
from bs4 import BeautifulSoup

try:
    import paho.mqtt.publish as mqtt_publish
except ImportError:
    print("警告: 无法导入 paho.mqtt.publish。MQTT 推送功能不可用。")
    mqtt_publish = None

try:
    from bark_sender import send_bark_notification
except ImportError:
    print("警告: 无法导入 bark_sender.py。")
    def send_bark_notification(device_key, body, title="", markdown="", **kwargs):
        print(f"[DUMMY BARK] To: {device_key}, Title: {title}, Body: {body}")
        return True, {"messageid": "dummy_id", "code": 200, "message": "Dummy success"}

try:
    from google import genai
    from google.genai import types
    from google.genai.errors import ClientError
except ImportError:
    print("警告: 无法导入 google.genai。Gemini 分析功能不可用。")
    genai = None
    types = None
    ClientError = None

from database import (
    get_db_connection, init_db, DATABASE_FILE, _db_lock,
    # Industry
    add_industry, get_all_industries, get_industry_by_id, update_industry,
    delete_industry, toggle_industry_active, update_industry_last_analysis,
    # RSS Sources (独立管理)
    add_rss_source, get_all_rss_sources, get_rss_source_by_id, update_rss_source,
    delete_rss_source, toggle_rss_source_active, update_source_last_fetched,
    # Industry ↔ Source 映射
    get_rss_sources_for_industry, get_selected_source_ids_for_industry, set_industry_sources,
    get_source_count_for_industry,
    # News
    insert_news_item, get_news_for_industry, get_news_for_industry_paged,
    get_source_news_paged, cleanup_old_news_items,
    # Analysis
    save_analysis_result, get_analysis_history, get_latest_analysis, get_analysis_by_id,
    # Gemini config
    get_gemini_config, save_gemini_config,
    # MQTT config
    get_mqtt_config, save_mqtt_config,
)

APP_SECRET_KEY = os.environ.get('APP_SECRET_KEY', os.urandom(24))
FEED_REQUEST_TIMEOUT = int(os.environ.get('FEED_REQUEST_TIMEOUT', 20))
BARK_MARKDOWN_CHUNK_SIZE = int(os.environ.get('BARK_MARKDOWN_CHUNK_SIZE', 1000))
OPENAI_COMPATIBLE_DEFAULT_MODEL = 'gpt-4o-mini'

# --- 北京时区定义 ---
BEIJING_TZ = timezone(timedelta(hours=8), 'Asia/Shanghai')

# --- 日志配置 (使用北京时间) ---
LOG_LEVEL_STR = os.environ.get('LOG_LEVEL', 'INFO').upper()
LOG_LEVEL = getattr(logging, LOG_LEVEL_STR, logging.INFO)

class BeijingTimeFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        dt_beijing = datetime.fromtimestamp(record.created, BEIJING_TZ)
        if datefmt:
            s = dt_beijing.strftime(datefmt)
        else:
            s = dt_beijing.strftime('%Y-%m-%d %H:%M:%S')
            s += f',{int(record.msecs):03d} CST'
        return s

logger_format_string = '%(asctime)s - %(levelname)s - %(name)s - %(message)s'
logger_date_format_string = '%Y-%m-%d %H:%M:%S'
beijing_formatter = BeijingTimeFormatter(fmt=logger_format_string, datefmt=logger_date_format_string)

root_logger = logging.getLogger()
root_logger.setLevel(LOG_LEVEL)
for handler in root_logger.handlers[:]:
    root_logger.removeHandler(handler)
console_handler = logging.StreamHandler()
console_handler.setFormatter(beijing_formatter)
root_logger.addHandler(console_handler)

logger = logging.getLogger(__name__)

app = Flask(__name__)
app.secret_key = APP_SECRET_KEY

# --- Jinja2 过滤器 ---
def format_datetime_to_beijing_time(dt_obj, fmt='%Y-%m-%d %H:%M:%S'):
    if dt_obj is None:
        return '从未'
    if not isinstance(dt_obj, datetime):
        return str(dt_obj)
    if dt_obj.tzinfo is None:
        dt_obj = dt_obj.replace(tzinfo=timezone.utc)
    beijing_dt = dt_obj.astimezone(BEIJING_TZ)
    return beijing_dt.strftime(fmt)

app.jinja_env.filters['beijing_time'] = format_datetime_to_beijing_time

scheduler = BackgroundScheduler(
    timezone=timezone.utc,
    executors={'default': {'type': 'threadpool', 'max_workers': 5}}
)

# ==================== 默认分析 Prompt ====================

DEFAULT_ANALYSIS_PROMPT = """你是一位专业的金融分析师。请基于以下"{industry_name}"行业的最新新闻资讯，进行综合分析。

## 输出格式（请严格遵守）

### {industry_name} 行业分析报告

**信号: [买入/卖出/持有/观望]** | 置信度: [XX]% | 情绪: [X.X]

#### 关键事件
1. ...

#### 分析摘要
[2-3句话核心分析]

#### 风险提示
- ...

#### 趋势展望
[短期趋势判断]

---
*基于 {news_count} 条新闻分析 | {analysis_time}*

## 以下是需要分析的新闻资讯：
{news_content}"""


# ==================== 辅助函数 ====================

def validate_cron_expression(cron_expr):
    """验证 cron 表达式是否有效"""
    try:
        parts = cron_expr.strip().split()
        if len(parts) != 5:
            return False
        CronTrigger.from_crontab(cron_expr, timezone=BEIJING_TZ)
        return True
    except Exception:
        return False

def parse_analysis_signal(analysis_text):
    """从 Gemini 分析输出中解析信号、置信度和情绪评分"""
    signal = None
    confidence = None
    sentiment_score = None

    signal_match = re.search(r'信号[:：]\s*\[?([买卖持观][入出有望]*)\]?', analysis_text)
    if signal_match:
        signal = signal_match.group(1)

    confidence_match = re.search(r'置信度[:：]\s*\[?(\d+)\]?%?', analysis_text)
    if confidence_match:
        try:
            confidence = int(confidence_match.group(1))
        except ValueError:
            pass

    sentiment_match = re.search(r'情绪[:：]\s*\[?([-]?\d+\.?\d*)\]?', analysis_text)
    if sentiment_match:
        try:
            sentiment_score = float(sentiment_match.group(1))
        except ValueError:
            pass

    return signal, confidence, sentiment_score


# ==================== MQTT 推送 ====================

def send_mqtt_notification(payload, is_test=False):
    if not mqtt_publish:
        logger.warning("MQTT 库 (paho-mqtt) 未加载，跳过 MQTT 推送。")
        return False

    mqtt_config = get_mqtt_config()
    if not mqtt_config or not mqtt_config['enabled']:
        if not is_test:
            return True
        logger.warning("尝试测试 MQTT 但其未在配置中启用。")
        return False

    if not all([mqtt_config['host'], mqtt_config['port'], mqtt_config['topic']]):
        logger.warning("MQTT 已启用但配置不完整，跳过推送。")
        return False

    auth = None
    if mqtt_config['username']:
        auth = {'username': mqtt_config['username'], 'password': mqtt_config['password']}

    try:
        logger.info(f"准备发送 MQTT 消息到主题 '{mqtt_config['topic']}'...")
        mqtt_publish.single(
            topic=mqtt_config['topic'],
            payload=json.dumps(payload, ensure_ascii=False),
            hostname=mqtt_config['host'],
            port=mqtt_config['port'],
            auth=auth,
            qos=1,
            retain=False
        )
        logger.info("MQTT 消息发送成功。")
        return True
    except Exception as e:
        logger.error(f"发送 MQTT 消息失败: {e}", exc_info=True)
        return False


# ==================== RSS 抓取 ====================

async def fetch_feed_content(url, source_id):
    headers = {'User-Agent': f'FinSentinel/1.0 (source_id:{source_id})'}
    timeout_config = aiohttp.ClientTimeout(total=FEED_REQUEST_TIMEOUT)
    async with aiohttp.ClientSession(timeout=timeout_config) as session:
        try:
            async with session.get(url, headers=headers) as response:
                response.raise_for_status()
                content = await response.read()
                return content
        except asyncio.TimeoutError:
            logger.error(f"抓取 RSS 源 {url} 超时 (超过 {FEED_REQUEST_TIMEOUT} 秒)。")
            return None
        except aiohttp.ClientResponseError as e:
            logger.error(f"抓取 RSS 源 {url} 时发生 HTTP 错误: {e.status} {e.message}")
            return None
        except aiohttp.ClientError as e:
            logger.error(f"抓取 RSS 源 {url} 失败: {e}")
            return None

def fetch_single_source(source_id):
    """抓取单个 RSS 源，存储新闻到数据库（不做关键词过滤，存储全部内容）"""
    source = get_rss_source_by_id(source_id)
    if not source or not source['is_active']:
        return 0

    total_new = 0
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    try:
        feed_content = loop.run_until_complete(fetch_feed_content(source['url'], source['id']))
    except Exception as e:
        logger.error(f"抓取 RSS 源 {source['name']} ({source['url']}) 时发生错误: {e}")
        loop.close()
        return 0

    if feed_content is None:
        loop.close()
        return 0

    feed_data = feedparser.parse(feed_content)
    if feed_data.bozo:
        logger.warning(f"RSS 源 {source['name']} ({source['url']}) 格式可能不正确: {type(feed_data.bozo_exception).__name__}")

    for entry in feed_data.entries:
        title = entry.get('title', '无标题')
        link = entry.get('link', '')
        if not link:
            # 某些 RSS 源（如 RSSHub 的部分路由）可能没有 link，尝试使用 id（guid）作为替代
            link = entry.get('id', '')
        if not link:
            # 如果 link 和 id 都为空，根据源 URL 和标题生成唯一标识
            hash_input = f"{source['url']}:{title}".encode('utf-8')
            link = f"{source['url']}#entry-{hashlib.md5(hash_input).hexdigest()[:12]}"

        raw_content = entry.get('summary', entry.get('description', ''))
        if raw_content:
            soup = BeautifulSoup(raw_content, "html.parser")
            content = soup.get_text(separator=' ', strip=True)
        else:
            content = ''

        published_at = None
        if hasattr(entry, 'published_parsed') and entry.published_parsed:
            try:
                from time import mktime
                published_at = datetime.fromtimestamp(mktime(entry.published_parsed), tz=timezone.utc)
            except Exception:
                pass

        result = insert_news_item(source['id'], title, link, content[:2000] if content else None, published_at)
        if result:
            total_new += 1

    update_source_last_fetched(source['id'])
    del feed_data
    loop.close()
    logger.info(f"RSS 源 '{source['name']}' 抓取完成，新增 {total_new} 条新闻。")
    return total_new


def fetch_all_sources_for_industry(industry_id, skip_auto_fetched=False):
    """抓取某行业关联的所有 RSS 源"""
    sources = get_rss_sources_for_industry(industry_id)
    if not sources:
        logger.info(f"行业 {industry_id} 没有关联 RSS 源。")
        return 0

    total_new = 0
    for source in sources:
        if skip_auto_fetched and source['fetch_interval_minutes'] and source['fetch_interval_minutes'] > 0:
            continue
        total_new += fetch_single_source(source['id'])

    logger.info(f"行业 {industry_id} 抓取完成，新增 {total_new} 条新闻。")
    return total_new


# ==================== AI 分析引擎 ====================

def get_ai_config_value(config, key, default=None):
    if not config:
        return default
    try:
        if key in config.keys():
            value = config[key]
            return default if value is None else value
    except (AttributeError, KeyError):
        pass
    return default


def normalize_ai_provider(provider):
    if provider == 'openai_compatible':
        return 'openai_compatible'
    return 'gemini'


def get_request_timeout(config):
    request_timeout = get_ai_config_value(config, 'request_timeout', 60)
    try:
        request_timeout = int(request_timeout)
    except (TypeError, ValueError):
        request_timeout = 60
    if request_timeout <= 0:
        request_timeout = 60
    return request_timeout


def fetch_openai_compatible_models(api_key, base_url, request_timeout=60):
    base_url = (base_url or '').strip().rstrip('/')
    if not api_key or not base_url:
        return []
    if not base_url.startswith(('http://', 'https://')):
        raise ValueError('OpenAI 兼容 Base URL 必须以 http:// 或 https:// 开头。')

    response = requests.get(
        f"{base_url}/models",
        headers={'Authorization': f"Bearer {api_key}"},
        timeout=request_timeout,
    )
    response.raise_for_status()
    data = response.json()
    models = []
    for item in data.get('data', []):
        model_id = item.get('id') if isinstance(item, dict) else None
        if model_id:
            models.append(model_id)
    return sorted(set(models))


def split_text_by_length(text, max_length):
    if not text:
        return ['']
    max_length = max(200, int(max_length or 1000))
    chunks = []
    remaining = text.strip()
    while remaining:
        if len(remaining) <= max_length:
            chunks.append(remaining)
            break
        split_at = remaining.rfind('\n\n', 0, max_length)
        if split_at < max_length // 2:
            split_at = remaining.rfind('\n', 0, max_length)
        if split_at < max_length // 2:
            split_at = max_length
        chunks.append(remaining[:split_at].strip())
        remaining = remaining[split_at:].strip()
    return chunks


def send_bark_markdown_chunks(device_key, title, markdown, sound='', group=''):
    chunks = split_text_by_length(markdown, BARK_MARKDOWN_CHUNK_SIZE)
    total = len(chunks)
    responses = []

    for index, chunk in enumerate(chunks, 1):
        chunk_title = title if total == 1 else f"{title} ({index}/{total})"
        success, response_data = send_bark_notification(
            device_key=device_key,
            title=chunk_title,
            body='',
            markdown=chunk,
            sound=sound,
            group=group,
        )
        responses.append(response_data)
        if not success:
            return False, response_data, index, total

    return True, {'parts': total, 'responses': responses}, total, total


def generate_with_gemini(config, prompt):
    if not genai or not types:
        raise RuntimeError("Gemini 库未加载，无法进行分析。")

    client = genai.Client(api_key=config['api_key'])

    config_kwargs = {}
    if config['use_google_search']:
        grounding_tool = types.Tool(google_search=types.GoogleSearch())
        config_kwargs['tools'] = [grounding_tool]

    generate_config = types.GenerateContentConfig(**config_kwargs)
    model_name = config['model'] or 'gemini-2.5-flash'
    response = client.models.generate_content(
        model=model_name,
        contents=prompt,
        config=generate_config,
    )
    return response.text, model_name


def generate_with_openai_compatible(config, prompt):
    base_url = get_ai_config_value(config, 'openai_base_url', '').strip().rstrip('/')
    if not base_url:
        raise ValueError("未配置 OpenAI 兼容 API Base URL。")

    model_name = (config['model'] or OPENAI_COMPATIBLE_DEFAULT_MODEL).strip()
    request_timeout = get_request_timeout(config)

    response = requests.post(
        f"{base_url}/chat/completions",
        headers={
            'Authorization': f"Bearer {config['api_key']}",
            'Content-Type': 'application/json',
        },
        json={
            'model': model_name,
            'messages': [
                {'role': 'user', 'content': prompt},
            ],
            'temperature': 0.2,
        },
        timeout=request_timeout,
    )
    response.raise_for_status()
    data = response.json()
    try:
        content = data['choices'][0]['message']['content']
    except (KeyError, IndexError, TypeError) as e:
        raise ValueError(f"OpenAI 兼容 API 返回格式异常: {data}") from e
    if not isinstance(content, str) or not content.strip():
        raise ValueError(f"OpenAI 兼容 API 返回内容为空: {data}")
    return content, model_name


def generate_analysis_text(config, prompt):
    provider = normalize_ai_provider(get_ai_config_value(config, 'provider', 'gemini'))
    if provider == 'openai_compatible':
        analysis_text, model_name = generate_with_openai_compatible(config, prompt)
        return analysis_text, 'OpenAI兼容', model_name

    analysis_text, model_name = generate_with_gemini(config, prompt)
    return analysis_text, 'Gemini', model_name

def run_industry_analysis(industry_id, is_test=False):
    """对某行业执行完整分析流程"""
    industry = get_industry_by_id(industry_id)
    if not industry:
        logger.warning(f"行业 {industry_id} 未找到，跳过分析。")
        return

    if not industry['is_active'] and not is_test:
        logger.info(f"行业 '{industry['name']}' 未激活，跳过分析。")
        return

    ai_cfg = get_gemini_config()
    provider = normalize_ai_provider(get_ai_config_value(ai_cfg, 'provider', 'gemini'))
    provider_label = 'OpenAI 兼容 API' if provider == 'openai_compatible' else 'Gemini'

    if not ai_cfg or not ai_cfg['api_key']:
        logger.warning(f"未配置 {provider_label} API Key，跳过分析。")
        return
    if provider == 'gemini' and (not genai or not types):
        logger.error("Gemini 库未加载，无法进行分析。")
        return

    # Step 1: 抓取 RSS (有独立抓取间隔的源会被跳过)
    logger.info(f"开始分析行业 '{industry['name']}' (ID: {industry_id})...")
    fetch_all_sources_for_industry(industry_id, skip_auto_fetched=True)

    # Step 2: 获取新闻
    lookback_hours = industry['lookback_hours'] or 24
    news_items = get_news_for_industry(industry_id, lookback_hours)

    # 应用关键词过滤（确保分析只使用相关新闻）
    filter_keywords_str = industry['filter_keywords'] if 'filter_keywords' in industry.keys() else None
    if filter_keywords_str:
        keywords = [kw.strip().lower() for kw in filter_keywords_str.split(',') if kw.strip()]
        if keywords:
            news_items = [item for item in news_items
                          if any(kw in (item['title'] + ' ' + (item['content'] or '')).lower() for kw in keywords)]

    if not news_items:
        logger.info(f"行业 '{industry['name']}' 在过去 {lookback_hours} 小时内没有新闻，跳过分析。")
        return

    # Step 3: 构建 prompt
    news_content_parts = []
    for i, item in enumerate(news_items[:100], 1):  # 限制最多100条
        source_name = item['source_name'] if 'source_name' in item.keys() else '未知来源'
        content_preview = (item['content'][:200] + '...') if item['content'] and len(item['content']) > 200 else (item['content'] or '')
        news_content_parts.append(f"{i}. [{source_name}] {item['title']}\n   {content_preview}")

    news_content = "\n\n".join(news_content_parts)
    analysis_time = datetime.now(BEIJING_TZ).strftime('%Y-%m-%d %H:%M:%S')

    prompt_template = industry['gemini_prompt'] or DEFAULT_ANALYSIS_PROMPT
    final_prompt = prompt_template.replace('{industry_name}', industry['name'])
    final_prompt = final_prompt.replace('{news_content}', news_content)
    final_prompt = final_prompt.replace('{news_count}', str(len(news_items)))
    final_prompt = final_prompt.replace('{analysis_time}', analysis_time)

    # Step 4: 调用 AI 模型
    try:
        analysis_text, active_provider_label, model_name = generate_analysis_text(ai_cfg, final_prompt)
        logger.info(f"{active_provider_label} 分析完成: 行业 '{industry['name']}' (Model: {model_name})")

    except Exception as e:
        if ClientError and isinstance(e, ClientError) and e.code == 429:
            logger.warning(f"Gemini API 限额已达 (429): {e.message}")
        elif isinstance(e, requests.exceptions.Timeout):
            logger.error(f"调用 {provider_label} 分析行业 '{industry['name']}' 超时: {e}")
        elif isinstance(e, requests.exceptions.HTTPError):
            error_body = e.response.text[:500] if e.response is not None else ''
            logger.error(f"调用 {provider_label} 分析行业 '{industry['name']}' 返回 HTTP 错误: {e} {error_body}")
        else:
            logger.error(f"调用 {provider_label} 分析行业 '{industry['name']}' 失败: {e}", exc_info=True)
        return

    # Step 5: 解析信号
    signal, confidence, sentiment_score = parse_analysis_signal(analysis_text)

    # Step 6: 存储结果
    save_analysis_result(
        industry_id=industry_id,
        analysis_text=analysis_text,
        signal=signal,
        confidence=confidence,
        sentiment_score=sentiment_score,
        news_count=len(news_items)
    )
    update_industry_last_analysis(industry_id, signal=signal)

    # Step 7: 推送通知（在 run_industry_analysis 函数中）
    signal_text = signal or '未知'
    confidence_text = f"{confidence}%" if confidence else 'N/A'
    sentiment_text = str(sentiment_score) if sentiment_score is not None else 'N/A'

    test_prefix = "[测试] " if is_test else ""
    bark_title = f"{test_prefix}{industry['name']} | 信号: {signal_text}"

    success, response_data, failed_part, total_parts = send_bark_markdown_chunks(
        device_key=industry['bark_key'],
        title=bark_title,
        sound="glass",
        group=f"舆情-{industry['name']}",
        markdown=analysis_text,
    )

    if success:
        logger.info(f"Bark 推送成功: {industry['name']} | 信号: {signal_text} | 分段: {total_parts}")
        
        # 构建 MQTT 消息 - 使用 body 字段而不是 content
        mqtt_payload = {
            'source': 'industry_analysis',
            'title': bark_title,
            'body': f"📊 行业: {industry['name']}\n📈 信号: {signal_text}\n🎯 置信度: {confidence_text}\n💭 情绪: {sentiment_text}\n📰 分析条数: {len(news_items)}\n\n{analysis_text[:1500]}",
            'link': '',
            'is_test': is_test,
            'timestamp': datetime.now(BEIJING_TZ).isoformat()
        }
        send_mqtt_notification(mqtt_payload)
    else:
        logger.error(f"Bark 推送失败: {industry['name']} | 分段: {failed_part}/{total_parts} | 错误: {response_data.get('message', response_data.get('error', '未知错误'))}")

    gc.collect()


# ==================== 调度管理 ====================

def schedule_industry_job(industry):
    """为行业注册 cron 调度任务"""
    job_id = f"analysis_{industry['id']}"
    try:
        existing_job = scheduler.get_job(job_id)
        if existing_job:
            scheduler.remove_job(job_id)
    except JobLookupError:
        pass
    except Exception as e:
        logger.error(f"移除任务 {job_id} 时发生错误: {e}")

    if not industry['is_active']:
        logger.info(f"行业 '{industry['name']}' 未激活，不调度分析任务。")
        return

    try:
        trigger = CronTrigger.from_crontab(industry['cron_expression'], timezone=BEIJING_TZ)
        scheduler.add_job(
            func=run_industry_analysis,
            trigger=trigger,
            args=[industry['id']],
            id=job_id,
            name=f"分析 {industry['name']}",
            replace_existing=True,
            misfire_grace_time=300
        )
        logger.info(f"已为 '{industry['name']}' (ID: {industry['id']}) 调度分析任务，Cron: {industry['cron_expression']} (北京时间)")
    except Exception as e:
        logger.error(f"为 '{industry['name']}' 调度分析任务失败: {e}", exc_info=True)

def schedule_industry_fetch_job(industry):
    """已废弃 - 抓取调度已移至 RSS 源级别"""
    pass

def schedule_source_fetch_job(source):
    """为 RSS 源注册独立抓取调度任务"""
    job_id = f"fetch_source_{source['id']}"
    try:
        existing_job = scheduler.get_job(job_id)
        if existing_job:
            scheduler.remove_job(job_id)
    except JobLookupError:
        pass
    except Exception as e:
        logger.error(f"移除抓取任务 {job_id} 时发生错误: {e}")

    fetch_interval = source['fetch_interval_minutes'] or 0
    if not source['is_active'] or fetch_interval <= 0:
        return

    try:
        trigger = IntervalTrigger(minutes=fetch_interval, timezone=timezone.utc)
        scheduler.add_job(
            func=fetch_single_source,
            trigger=trigger,
            args=[source['id']],
            id=job_id,
            name=f"抓取 {source['name']}",
            replace_existing=True,
            misfire_grace_time=120
        )
        logger.info(f"已为 RSS 源 '{source['name']}' (ID: {source['id']}) 调度独立抓取任务，间隔: {fetch_interval} 分钟")
    except Exception as e:
        logger.error(f"为 RSS 源 '{source['name']}' 调度独立抓取任务失败: {e}", exc_info=True)

def schedule_cleanup_job():
    job_id = "cleanup_news_items"
    try:
        existing_job = scheduler.get_job(job_id)
        if existing_job:
            scheduler.remove_job(job_id)
    except JobLookupError:
        pass
    try:
        scheduler.add_job(
            func=cleanup_old_news_items,
            trigger=IntervalTrigger(days=1, timezone=timezone.utc),
            id=job_id,
            name="清理旧新闻",
            replace_existing=True,
            next_run_time=datetime.now(timezone.utc) + timedelta(minutes=10)
        )
        logger.info("已调度每日清理任务。")
    except Exception as e:
        logger.error(f"调度清理任务失败: {e}", exc_info=True)

def reschedule_all_jobs():
    logger.info("重新加载并调度所有任务...")
    # 移除所有旧的分析和抓取任务
    for job in scheduler.get_jobs():
        if job.id.startswith("analysis_") or job.id.startswith("fetch_source_") or job.id.startswith("fetch_") or job.id == "cleanup_news_items":
            try:
                scheduler.remove_job(job.id)
            except JobLookupError:
                pass

    # 调度行业分析任务
    industries = get_all_industries()
    for industry in industries:
        schedule_industry_job(industry)

    # 调度 RSS 源独立抓取任务
    all_sources = get_all_rss_sources()
    for source in all_sources:
        schedule_source_fetch_job(source)

    schedule_cleanup_job()
    logger.info(f"所有任务调度完成，共 {len(industries)} 个行业, {len(all_sources)} 个 RSS 源。")


# ==================== Flask 路由 ====================

@app.route('/', methods=['GET'])
def index():
    industries = get_all_industries()
    # 为每个行业附加 RSS 源数量和下次运行时间
    industries_data = []
    for ind in industries:
        ind_dict = dict(ind)
        ind_dict['source_count'] = get_source_count_for_industry(ind['id'])
        job = scheduler.get_job(f"analysis_{ind['id']}")
        ind_dict['next_run'] = job.next_run_time if job else None
        industries_data.append(ind_dict)
    return render_template('index.html', industries=industries_data)


@app.route('/industry/add', methods=['GET', 'POST'])
def add_industry_page():
    if request.method == 'POST':
        name = request.form.get('name', '').strip()
        bark_key = request.form.get('bark_key', '').strip()
        cron_expression = request.form.get('cron_expression', '0 9 * * 1-5').strip()
        lookback_hours_str = request.form.get('lookback_hours', '24').strip()
        gemini_prompt = request.form.get('gemini_prompt', '').strip() or None
        filter_keywords = request.form.get('filter_keywords', '').strip() or None

        if not all([name, bark_key, cron_expression]):
            flash('行业名称、Bark Key 和 Cron 表达式为必填项。', 'error')
            all_sources = get_all_rss_sources()
            return render_template('edit_industry.html', industry=None, all_sources=all_sources,
                                   selected_source_ids=[], form_data=request.form)

        if not validate_cron_expression(cron_expression):
            flash('Cron 表达式格式无效。', 'error')
            all_sources = get_all_rss_sources()
            return render_template('edit_industry.html', industry=None, all_sources=all_sources,
                                   selected_source_ids=[], form_data=request.form)

        try:
            lookback_hours = int(lookback_hours_str)
            if lookback_hours < 1:
                lookback_hours = 24
        except ValueError:
            lookback_hours = 24

        industry_id = add_industry(name, bark_key, cron_expression, gemini_prompt, lookback_hours,
                                   filter_keywords)
        if industry_id:
            # 处理关联 RSS 源
            source_ids = request.form.getlist('source_ids[]')
            source_ids = [int(sid) for sid in source_ids if sid.isdigit()]
            set_industry_sources(industry_id, source_ids)

            new_industry = get_industry_by_id(industry_id)
            if new_industry:
                schedule_industry_job(new_industry)
            flash(f"行业 '{name}' 添加成功。", 'success')
        else:
            flash(f"添加行业 '{name}' 失败，名称可能已存在。", 'error')

        return redirect(url_for('index'))

    all_sources = get_all_rss_sources()
    return render_template('edit_industry.html', industry=None, all_sources=all_sources,
                           selected_source_ids=[], form_data={})


@app.route('/industry/edit/<int:industry_id>', methods=['GET', 'POST'])
def edit_industry_page(industry_id):
    industry = get_industry_by_id(industry_id)
    if not industry:
        flash("未找到该行业。", 'error')
        return redirect(url_for('index'))

    if request.method == 'POST':
        name = request.form.get('name', '').strip()
        bark_key = request.form.get('bark_key', '').strip()
        cron_expression = request.form.get('cron_expression', '0 9 * * 1-5').strip()
        lookback_hours_str = request.form.get('lookback_hours', '24').strip()
        gemini_prompt = request.form.get('gemini_prompt', '').strip() or None
        filter_keywords = request.form.get('filter_keywords', '').strip() or None

        if not all([name, bark_key, cron_expression]):
            flash('行业名称、Bark Key 和 Cron 表达式为必填项。', 'error')
            all_sources = get_all_rss_sources()
            selected_source_ids = get_selected_source_ids_for_industry(industry_id)
            return render_template('edit_industry.html', industry=industry, all_sources=all_sources,
                                   selected_source_ids=selected_source_ids, form_data=request.form)

        if not validate_cron_expression(cron_expression):
            flash('Cron 表达式格式无效。', 'error')
            all_sources = get_all_rss_sources()
            selected_source_ids = get_selected_source_ids_for_industry(industry_id)
            return render_template('edit_industry.html', industry=industry, all_sources=all_sources,
                                   selected_source_ids=selected_source_ids, form_data=request.form)

        try:
            lookback_hours = int(lookback_hours_str)
            if lookback_hours < 1:
                lookback_hours = 24
        except ValueError:
            lookback_hours = 24

        success, error_msg = update_industry(industry_id, name, bark_key, cron_expression, gemini_prompt,
                                             lookback_hours, filter_keywords)
        if success:
            # 更新关联 RSS 源
            source_ids = request.form.getlist('source_ids[]')
            source_ids = [int(sid) for sid in source_ids if sid.isdigit()]
            set_industry_sources(industry_id, source_ids)

            updated_industry = get_industry_by_id(industry_id)
            if updated_industry:
                schedule_industry_job(updated_industry)
            flash(f"行业 '{name}' 更新成功。", 'success')
        else:
            flash(f"更新行业 '{name}' 失败: {error_msg}", 'error')
            all_sources = get_all_rss_sources()
            selected_source_ids = get_selected_source_ids_for_industry(industry_id)
            return render_template('edit_industry.html', industry=industry, all_sources=all_sources,
                                   selected_source_ids=selected_source_ids, form_data=request.form)

        return redirect(url_for('index'))

    all_sources = get_all_rss_sources()
    selected_source_ids = get_selected_source_ids_for_industry(industry_id)
    return render_template('edit_industry.html', industry=industry, all_sources=all_sources,
                           selected_source_ids=selected_source_ids, form_data={})


@app.route('/industry/delete/<int:industry_id>')
def delete_industry_page(industry_id):
    industry = get_industry_by_id(industry_id)
    if industry:
        job_id = f"analysis_{industry['id']}"
        try:
            scheduler.remove_job(job_id)
        except JobLookupError:
            pass

        delete_industry(industry_id)
        flash(f"行业 '{industry['name']}' 已删除。", 'success')
    else:
        flash("未找到要删除的行业。", 'error')
    return redirect(url_for('index'))


@app.route('/industry/toggle/<int:industry_id>')
def toggle_industry_page(industry_id):
    industry = get_industry_by_id(industry_id)
    if not industry:
        flash("未找到该行业。", 'error')
        return redirect(url_for('index'))

    new_status = toggle_industry_active(industry_id)
    if new_status is not None:
        updated = get_industry_by_id(industry_id)
        if updated:
            if new_status:
                schedule_industry_job(updated)
            else:
                job_id = f"analysis_{industry_id}"
                try:
                    scheduler.remove_job(job_id)
                except JobLookupError:
                    pass
        status_text = "激活" if new_status else "暂停"
        flash(f"行业 '{industry['name']}' 已设置为 {status_text} 状态。", 'success')
    else:
        flash("切换状态失败。", 'error')
    return redirect(url_for('index'))


@app.route('/industry/test/<int:industry_id>')
def test_industry_analysis(industry_id):
    industry = get_industry_by_id(industry_id)
    if not industry:
        flash("未找到该行业。", 'error')
        return redirect(url_for('index'))

    ai_cfg = get_gemini_config()
    provider = normalize_ai_provider(get_ai_config_value(ai_cfg, 'provider', 'gemini'))
    provider_label = 'OpenAI 兼容 API' if provider == 'openai_compatible' else 'Gemini'
    if not ai_cfg or not ai_cfg['api_key']:
        flash(f'未配置 {provider_label} API Key，请先在 AI 分析配置页面设置。', 'error')
        return redirect(url_for('index'))

    flash(f"正在测试分析行业 '{industry['name']}'... 请检查 Bark 推送。", 'info')
    try:
        run_industry_analysis(industry_id, is_test=True)
    except Exception as e:
        logger.error(f"测试分析行业 '{industry['name']}' 时发生错误: {e}", exc_info=True)
        flash(f"测试分析出错: {e}", 'error')
    return redirect(url_for('index'))


@app.route('/industry/news/<int:industry_id>')
def industry_news(industry_id):
    industry = get_industry_by_id(industry_id)
    if not industry:
        flash("未找到该行业。", 'error')
        return redirect(url_for('index'))

    page = request.args.get('page', 1, type=int)
    if page < 1:
        page = 1
    per_page = 50

    # 可选: 通过 ?refresh=1 触发刷新抓取
    if request.args.get('refresh') == '1':
        new_count = fetch_all_sources_for_industry(industry_id)
        flash(f"已刷新抓取，新增 {new_count} 条新闻。", 'success')
        return redirect(url_for('industry_news', industry_id=industry_id, page=page))

    # 使用行业的关键词过滤
    keyword_filter = industry['filter_keywords'] if 'filter_keywords' in industry.keys() else None
    news_items, total_count = get_news_for_industry_paged(industry_id, page, per_page, keyword_filter)

    total_pages = (total_count + per_page - 1) // per_page if total_count > 0 else 1
    return render_template('news_items.html', industry=industry, news_items=news_items,
                           page=page, total_pages=total_pages, total_count=total_count)


@app.route('/industry/history/<int:industry_id>')
def industry_history(industry_id):
    industry = get_industry_by_id(industry_id)
    if not industry:
        flash("未找到该行业。", 'error')
        return redirect(url_for('index'))

    history = get_analysis_history(industry_id)
    return render_template('analysis_history.html', industry=industry, history=history)


@app.route('/analysis/<int:analysis_id>')
def analysis_detail(analysis_id):
    analysis = get_analysis_by_id(analysis_id)
    if not analysis:
        flash("未找到该分析记录。", 'error')
        return redirect(url_for('index'))
    return render_template('analysis_history.html', industry=None, history=None, detail=analysis)


# ==================== RSS 源管理路由 ====================

@app.route('/rss_sources')
def rss_sources_page():
    sources = get_all_rss_sources()
    sources_data = []
    for src in sources:
        src_dict = dict(src)
        job = scheduler.get_job(f"fetch_source_{src['id']}")
        src_dict['next_fetch'] = job.next_run_time if job else None
        sources_data.append(src_dict)
    return render_template('rss_sources.html', sources=sources_data)


@app.route('/rss_sources/add', methods=['GET', 'POST'])
def add_rss_source_page():
    if request.method == 'POST':
        name = request.form.get('name', '').strip()
        url = request.form.get('url', '').strip()
        fetch_interval_str = request.form.get('fetch_interval_minutes', '0').strip()

        if not all([name, url]):
            flash('源名称和 URL 为必填项。', 'error')
            return render_template('edit_rss_source.html', source=None, form_data=request.form)

        try:
            fetch_interval_minutes = int(fetch_interval_str)
            if fetch_interval_minutes < 0:
                fetch_interval_minutes = 0
        except ValueError:
            fetch_interval_minutes = 0

        source_id = add_rss_source(name, url, fetch_interval_minutes)
        if source_id:
            new_source = get_rss_source_by_id(source_id)
            if new_source:
                schedule_source_fetch_job(new_source)
            flash(f"RSS 源 '{name}' 添加成功。", 'success')
        else:
            flash(f"添加 RSS 源失败，URL 可能已存在。", 'error')

        return redirect(url_for('rss_sources_page'))

    return render_template('edit_rss_source.html', source=None, form_data={})


@app.route('/rss_sources/edit/<int:source_id>', methods=['GET', 'POST'])
def edit_rss_source_page(source_id):
    source = get_rss_source_by_id(source_id)
    if not source:
        flash("未找到该 RSS 源。", 'error')
        return redirect(url_for('rss_sources_page'))

    if request.method == 'POST':
        name = request.form.get('name', '').strip()
        url = request.form.get('url', '').strip()
        fetch_interval_str = request.form.get('fetch_interval_minutes', '0').strip()

        if not all([name, url]):
            flash('源名称和 URL 为必填项。', 'error')
            return render_template('edit_rss_source.html', source=source, form_data=request.form)

        try:
            fetch_interval_minutes = int(fetch_interval_str)
            if fetch_interval_minutes < 0:
                fetch_interval_minutes = 0
        except ValueError:
            fetch_interval_minutes = 0

        success, error_msg = update_rss_source(source_id, name, url, fetch_interval_minutes)
        if success:
            updated_source = get_rss_source_by_id(source_id)
            if updated_source:
                schedule_source_fetch_job(updated_source)
            flash(f"RSS 源 '{name}' 更新成功。", 'success')
        else:
            flash(f"更新 RSS 源失败: {error_msg}", 'error')
            return render_template('edit_rss_source.html', source=source, form_data=request.form)

        return redirect(url_for('rss_sources_page'))

    return render_template('edit_rss_source.html', source=source, form_data={})


@app.route('/rss_sources/delete/<int:source_id>')
def delete_rss_source_page(source_id):
    source = get_rss_source_by_id(source_id)
    if source:
        job_id = f"fetch_source_{source['id']}"
        try:
            scheduler.remove_job(job_id)
        except JobLookupError:
            pass
        delete_rss_source(source_id)
        flash(f"RSS 源 '{source['name']}' 已删除。", 'success')
    else:
        flash("未找到要删除的 RSS 源。", 'error')
    return redirect(url_for('rss_sources_page'))


@app.route('/rss_sources/toggle/<int:source_id>')
def toggle_rss_source_page(source_id):
    source = get_rss_source_by_id(source_id)
    if not source:
        flash("未找到该 RSS 源。", 'error')
        return redirect(url_for('rss_sources_page'))

    new_status = toggle_rss_source_active(source_id)
    if new_status is not None:
        updated = get_rss_source_by_id(source_id)
        if updated:
            schedule_source_fetch_job(updated)
        else:
            job_id = f"fetch_source_{source_id}"
            try:
                scheduler.remove_job(job_id)
            except JobLookupError:
                pass
        status_text = "激活" if new_status else "暂停"
        flash(f"RSS 源 '{source['name']}' 已设置为 {status_text} 状态。", 'success')
    else:
        flash("切换状态失败。", 'error')
    return redirect(url_for('rss_sources_page'))


@app.route('/rss_sources/news/<int:source_id>')
def source_news_page(source_id):
    source = get_rss_source_by_id(source_id)
    if not source:
        flash("未找到该 RSS 源。", 'error')
        return redirect(url_for('rss_sources_page'))

    page = request.args.get('page', 1, type=int)
    if page < 1:
        page = 1
    per_page = 50

    # 可选: 通过 ?refresh=1 触发刷新抓取
    if request.args.get('refresh') == '1':
        new_count = fetch_single_source(source_id)
        flash(f"已刷新抓取，新增 {new_count} 条新闻。", 'success')
        return redirect(url_for('source_news_page', source_id=source_id, page=page))

    news_items, total_count = get_source_news_paged(source_id, page, per_page)
    total_pages = (total_count + per_page - 1) // per_page if total_count > 0 else 1
    return render_template('source_news_items.html', source=source, news_items=news_items,
                           page=page, total_pages=total_pages, total_count=total_count)


@app.route('/gemini_config', methods=['GET', 'POST'])
def gemini_config_page():
    if request.method == 'POST':
        existing_config = get_gemini_config()
        provider = normalize_ai_provider(request.form.get('provider', 'gemini').strip())
        form_api_key = request.form.get('api_key', '').strip()
        api_key_hidden = request.form.get('api_key_hidden', '').strip()
        api_key_hidden_provider = normalize_ai_provider(request.form.get('api_key_hidden_provider', provider).strip())
        default_model = 'gemini-2.5-flash' if provider == 'gemini' else 'gpt-4o-mini'
        model = request.form.get('model', default_model).strip() or default_model
        if provider == 'openai_compatible' and model.startswith('gemini-'):
            model = 'gpt-4o-mini'
        use_google_search = 'use_google_search' in request.form
        openai_base_url = request.form.get('openai_base_url', '').strip().rstrip('/') or None
        request_timeout_str = request.form.get('request_timeout', '60').strip()

        if form_api_key == '********':
            if api_key_hidden_provider == provider:
                actual_api_key = api_key_hidden
            elif provider == 'openai_compatible':
                actual_api_key = get_ai_config_value(existing_config, 'openai_api_key', '')
            else:
                actual_api_key = get_ai_config_value(existing_config, 'gemini_api_key', '')
        else:
            actual_api_key = form_api_key

        try:
            request_timeout = int(request_timeout_str)
            if request_timeout <= 0:
                raise ValueError
        except ValueError:
            flash('请求超时时间必须是大于 0 的整数秒。', 'error')
            config_data = {
                'provider': provider,
                'api_key': actual_api_key,
                'model': model,
                'use_google_search': use_google_search,
                'openai_base_url': openai_base_url,
                'request_timeout': request_timeout_str,
            }
            return render_template('gemini_config.html', config=config_data, available_models=[])

        if provider == 'openai_compatible' and not openai_base_url:
            flash('使用 OpenAI 兼容 API 时必须填写 Base URL，例如 https://api.openai.com/v1。', 'error')
            config_data = {
                'provider': provider,
                'api_key': actual_api_key,
                'model': model,
                'use_google_search': use_google_search,
                'openai_base_url': openai_base_url,
                'request_timeout': request_timeout,
            }
            return render_template('gemini_config.html', config=config_data, available_models=[])

        if provider == 'openai_compatible' and not openai_base_url.startswith(('http://', 'https://')):
            flash('OpenAI 兼容 Base URL 必须以 http:// 或 https:// 开头。', 'error')
            config_data = {
                'provider': provider,
                'api_key': actual_api_key,
                'model': model,
                'use_google_search': use_google_search,
                'openai_base_url': openai_base_url,
                'request_timeout': request_timeout,
            }
            return render_template('gemini_config.html', config=config_data, available_models=[])

        if save_gemini_config(actual_api_key, model, use_google_search, provider, openai_base_url, request_timeout):
            flash('AI 分析配置已保存。', 'success')
        else:
            flash('保存 AI 分析配置失败。', 'error')

        return redirect(url_for('gemini_config_page'))

    config = get_gemini_config()
    provider = normalize_ai_provider(get_ai_config_value(config, 'provider', 'gemini'))

    available_models = []
    model_fetch_error = None
    if provider == 'gemini' and config and config['api_key'] and genai:
        try:
            client = genai.Client(api_key=config['api_key'])
            for model in client.models.list():
                if 'generateContent' in model.supported_actions:
                    available_models.append(model.name.replace('models/', ''))
            available_models.sort()
        except Exception as e:
            logger.error(f"获取模型列表失败: {e}")
    elif provider == 'openai_compatible' and config and config['api_key'] and get_ai_config_value(config, 'openai_base_url'):
        try:
            available_models = fetch_openai_compatible_models(
                api_key=config['api_key'],
                base_url=config['openai_base_url'],
                request_timeout=get_request_timeout(config),
            )
            if config['model'] and config['model'] not in available_models:
                available_models.insert(0, config['model'])
        except Exception as e:
            logger.error(f"获取 OpenAI 兼容模型列表失败: {e}")
            model_fetch_error = f"获取 OpenAI 兼容模型列表失败：{e}。如果服务商不支持 /models，请手动填写模型名。"

    return render_template('gemini_config.html', config=config, available_models=available_models,
                           model_fetch_error=model_fetch_error)


@app.route('/mqtt_config', methods=['GET', 'POST'])
def mqtt_config():
    if request.method == 'POST':
        enabled = 'mqtt_enabled' in request.form
        host = request.form.get('mqtt_host', '').strip()
        port_str = request.form.get('mqtt_port', '1883').strip()
        topic = request.form.get('mqtt_topic', '').strip()
        username = request.form.get('mqtt_username', '').strip()
        password = request.form.get('mqtt_password', '').strip()

        try:
            port = int(port_str)
        except (ValueError, TypeError):
            flash('端口必须是有效的数字。', 'error')
            config_data = {
                'enabled': enabled, 'host': host, 'port': port_str,
                'topic': topic, 'username': username, 'password': password
            }
            return render_template('mqtt_config.html', config=config_data)

        if enabled and not all([host, port, topic]):
            flash('启用 MQTT 时，主机、端口和主题字段都是必填的。', 'error')
            config_data = {
                'enabled': enabled, 'host': host, 'port': port,
                'topic': topic, 'username': username, 'password': password
            }
            return render_template('mqtt_config.html', config=config_data)

        if save_mqtt_config(enabled, host, port, topic, username, password):
            flash('MQTT 配置已成功保存。', 'success')
        else:
            flash('保存 MQTT 配置时发生错误。', 'error')

        return redirect(url_for('index'))

    config = get_mqtt_config()
    return render_template('mqtt_config.html', config=config or {})


@app.route('/test_mqtt')
def test_mqtt():
    test_payload = {
        'source': 'test_button',
        'title': 'MQTT 连接测试',
        'body': f'这是一条来自金融舆情追踪系统的测试消息。发送时间: {datetime.now(BEIJING_TZ).strftime("%Y-%m-%d %H:%M:%S")}',
        'is_test': True
    }
    if send_mqtt_notification(test_payload, is_test=True):
        flash('MQTT 测试消息已成功发送。', 'success')
    else:
        flash('MQTT 测试消息发送失败，请检查配置。', 'error')
    return redirect(url_for('mqtt_config'))


# ==================== 应用初始化和启动 ====================

db_dir_path = os.path.dirname(DATABASE_FILE)
if not os.path.exists(db_dir_path):
    try:
        os.makedirs(db_dir_path)
        logger.info(f"数据目录 {db_dir_path} 已创建。")
    except OSError as e:
        logger.critical(f"无法创建数据目录 {db_dir_path}: {e}。", exc_info=True)

try:
    init_db()
except Exception as e:
    logger.critical(f"初始化数据库失败: {e}。", exc_info=True)

if not scheduler.running:
    try:
        scheduler.start(paused=False)
        logger.info("调度器已启动。")
        reschedule_all_jobs()
    except Exception as e:
        logger.critical(f"调度器启动失败: {e}", exc_info=True)
else:
    logger.warning("调度器已在运行。")

if __name__ == '__main__':
    logger.info("以开发模式启动金融舆情追踪系统...")

    flask_debug_mode = os.environ.get('FLASK_DEBUG', 'False').lower() == 'true'
    use_reloader_val = os.environ.get('FLASK_USE_RELOADER', 'False').lower() == 'true'

    for flask_handler in app.logger.handlers:
        flask_handler.setFormatter(beijing_formatter)

    werkzeug_logger = logging.getLogger('werkzeug')
    for werkzeug_handler in werkzeug_logger.handlers[:]:
        werkzeug_logger.removeHandler(werkzeug_handler)
    werkzeug_console_handler = logging.StreamHandler()
    werkzeug_console_handler.setFormatter(beijing_formatter)
    werkzeug_logger.addHandler(werkzeug_console_handler)
    werkzeug_logger.propagate = False

    aps_logger = logging.getLogger('apscheduler')
    for aps_handler in aps_logger.handlers[:]:
        aps_logger.removeHandler(aps_handler)
    aps_console_handler = logging.StreamHandler()
    aps_console_handler.setFormatter(beijing_formatter)
    aps_logger.addHandler(aps_console_handler)
    aps_logger.setLevel(os.environ.get('APS_LOG_LEVEL', 'WARNING').upper())

    app.run(host='0.0.0.0', port=5000, debug=flask_debug_mode, use_reloader=use_reloader_val)

    logger.info("正在关闭...")
    if scheduler.running:
        try:
            scheduler.shutdown()
            logger.info("调度器已关闭。")
        except Exception as e:
            logger.error(f"关闭调度器时出错: {e}", exc_info=True)

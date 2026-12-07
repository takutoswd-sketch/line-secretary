"""
LINE秘書 - ボイスメモ → 議事録サーバー
LINE音声メッセージ → Whisper文字起こし → Claude議事録 → LINE返信
LINEレシート画像 → Claude Vision読み取り → スプレッドシート記帳 → LINE返信
"""

import os
import base64
import tempfile
import logging
import json
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path

JST = ZoneInfo("Asia/Tokyo")

def now_jst() -> datetime:
    """日本時間の現在時刻（サーバーはUTCで動いているため必ずこれを使う）"""
    return datetime.now(JST)

import subprocess
import threading
import time

import imageio_ffmpeg
FFMPEG = imageio_ffmpeg.get_ffmpeg_exe()

import httpx
import openai
import anthropic
import uvicorn
from fastapi import FastAPI, Request, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse, FileResponse
from linebot.v3 import WebhookParser
from linebot.v3.messaging import (
    Configuration,
    ApiClient,
    MessagingApi,
    ReplyMessageRequest,
    PushMessageRequest,
    TextMessage,
)
from linebot.v3.webhooks import MessageEvent, AudioMessageContent, TextMessageContent, PostbackEvent
from linebot.v3.exceptions import InvalidSignatureError

# ─────────────────────────────────────────
# 設定読み込み
# ─────────────────────────────────────────

CONFIG_DIR = Path.home() / "Documents/Claude/Scheduled/config"

def load_env():
    env_file = CONFIG_DIR / "line_secretary.env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, val = line.split("=", 1)
                os.environ.setdefault(key.strip(), val.strip())

load_env()

# 環境変数優先、なければファイルから読む（ローカル用）
def _read_token():
    if os.environ.get("LINE_TOKEN"):
        return os.environ["LINE_TOKEN"].strip()
    token_file = CONFIG_DIR / "line_token.txt"
    if token_file.exists():
        return token_file.read_text().splitlines()[0].strip()
    return ""

LINE_TOKEN          = _read_token()
LINE_CHANNEL_SECRET = os.environ.get("LINE_CHANNEL_SECRET", "")
OPENAI_API_KEY      = os.environ.get("OPENAI_API_KEY", "")
ANTHROPIC_API_KEY   = os.environ.get("ANTHROPIC_API_KEY", "")
NOTIFY_KEY          = os.environ.get("NOTIFY_KEY", "").strip()
LINE_USER_ID        = os.environ.get("LINE_USER_ID", "").strip()
RAILWAY_DOMAIN      = os.environ.get("RAILWAY_PUBLIC_DOMAIN", "").strip()
MAC_SERVER_URL      = os.environ.get("MAC_SERVER_URL", "").strip().rstrip("/")


# ─────────────────────────────────────────
# クライアント初期化
# ─────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(),
        *([logging.FileHandler(CONFIG_DIR / "line_secretary.log")]
          if CONFIG_DIR.exists() else []),
    ]
)
logger = logging.getLogger(__name__)

line_config = Configuration(access_token=LINE_TOKEN)
parser = WebhookParser(LINE_CHANNEL_SECRET)
openai_client = openai.OpenAI(api_key=OPENAI_API_KEY)
claude_client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)

app = FastAPI(title="LINE秘書")

# ─────────────────────────────────────────
# Webhook エンドポイント
# ─────────────────────────────────────────

@app.get("/")
def health():
    return {"status": "LINE秘書 稼働中 🤖", "time": now_jst().isoformat(),
            "features": ["approval-postback-v1"]}


@app.get("/notify")
def notify(key: str = "", text: str = ""):
    """スケジュールタスク等からのLINE通知中継（GET）。
    実行環境からLINE APIへ直接アクセスできないため、このサーバーが中継する。"""
    if not NOTIFY_KEY or key != NOTIFY_KEY:
        raise HTTPException(status_code=403, detail="invalid key")
    if not text.strip():
        raise HTTPException(status_code=400, detail="text required")
    if not LINE_USER_ID:
        raise HTTPException(status_code=500, detail="LINE_USER_ID not set")
    _push(LINE_USER_ID, text[:4900])
    logger.info(f"Notify sent ({len(text)} chars)")
    return {"status": "sent"}


@app.get("/job/transcribe")
def job_transcribe(background_tasks: BackgroundTasks, key: str = "", name: str = ""):
    """リポジトリ同梱の音声ファイル（transcribe_queue/）をWhisperで文字起こし（非同期）"""
    if not NOTIFY_KEY or key != NOTIFY_KEY:
        raise HTTPException(status_code=403, detail="invalid key")
    audio = Path(__file__).parent / "transcribe_queue" / name
    if not audio.exists():
        raise HTTPException(status_code=404, detail=f"not found: {name}")
    background_tasks.add_task(_transcribe_to_tmp, audio)
    return {"status": "started", "file": name}


def _transcribe_to_tmp(audio_path: Path):
    out = Path("/tmp") / (audio_path.stem + ".txt")
    try:
        logger.info(f"Transcribing: {audio_path.name}")
        text = _transcribe(str(audio_path))  # 24MB超は自動で分割して起こす
        out.write_text(text)
        logger.info(f"Transcribed: {len(text)} chars")
    except Exception as e:
        out.write_text(f"ERROR: {e}")
        logger.error(f"Transcribe error: {e}", exc_info=True)


@app.get("/job/result")
def job_result(key: str = "", name: str = ""):
    """文字起こし結果の取得"""
    if not NOTIFY_KEY or key != NOTIFY_KEY:
        raise HTTPException(status_code=403, detail="invalid key")
    out = Path("/tmp") / (Path(name).stem + ".txt")
    if not out.exists():
        return {"status": "processing"}
    return {"status": "done", "text": out.read_text()}


JARVIS_FORWARD_URL = os.environ.get("JARVIS_FORWARD_URL", "").strip()
_jarvis_test = {"on": False}   # 澤田さんが「テストモード」と送ると、本人のメッセージも受付へ回して試せる


def _forward_to_jarvis(destination: str, raw_events: list, test: bool = False):
    """澤田さん以外（協力業者さん）からのイベントを JARVIS 協力業者受付（GAS）へそのまま転送する"""
    try:
        with httpx.Client(timeout=300, follow_redirects=True) as client:
            client.post(JARVIS_FORWARD_URL, json={"destination": destination, "events": raw_events, "jarvisTest": test})
        logger.info(f"Forwarded {len(raw_events)} event(s) to JARVIS")
    except Exception as e:
        logger.error(f"JARVIS forward error: {e}", exc_info=True)


def _is_test_toggle(e: dict) -> bool:
    return ((e.get("message") or {}).get("text") or "").strip() == "テストモード"


@app.post("/webhook")
async def webhook(request: Request, background_tasks: BackgroundTasks):
    signature = request.headers.get("X-Line-Signature", "")
    body = await request.body()

    try:
        events = parser.parse(body.decode("utf-8"), signature)
    except InvalidSignatureError:
        logger.warning("Invalid signature")
        raise HTTPException(status_code=400, detail="Invalid signature")

    # 振り分け：澤田さん本人（LINE_USER_ID）以外のイベントは JARVIS 受付へ回す。
    # LINE_USER_ID か JARVIS_FORWARD_URL が未設定なら、従来どおり全部ここで処理する。
    if LINE_USER_ID and JARVIS_FORWARD_URL:
        raw = json.loads(body.decode("utf-8"))
        raw_events = raw.get("events", [])
        dest = raw.get("destination", "")
        mine = [e for e in raw_events if (e.get("source") or {}).get("userId") == LINE_USER_ID]
        others = [e for e in raw_events if (e.get("source") or {}).get("userId") != LINE_USER_ID]
        if any(_is_test_toggle(e) for e in mine):
            _jarvis_test["on"] = not _jarvis_test["on"]
            background_tasks.add_task(_push, LINE_USER_ID,
                "テストモードにしました。澤田さんのメッセージも協力業者の受付に回します（もう一度「テストモード」で解除）。"
                if _jarvis_test["on"] else "テストモードを解除しました。")
            mine = [e for e in mine if not _is_test_toggle(e)]
        if others:
            background_tasks.add_task(_forward_to_jarvis, dest, others)
        if _jarvis_test["on"]:
            if mine:
                background_tasks.add_task(_forward_to_jarvis, dest, mine, True)
            events = []
        else:
            events = [ev for ev in events
                      if getattr(getattr(ev, "source", None), "user_id", None) == LINE_USER_ID
                      and (getattr(getattr(ev, "message", None), "text", "") or "").strip() != "テストモード"]

    AUDIO_EXTENSIONS = {".m4a", ".mp3", ".wav", ".aac", ".ogg", ".flac", ".mp4"}

    for event in events:
        msg = getattr(event, "message", None)
        msg_type = getattr(msg, "type", "N/A")
        logger.info(f"Event: {type(event).__name__}, msg_type: {msg_type}")

        if isinstance(event, PostbackEvent):
            data = getattr(getattr(event, "postback", None), "data", "") or ""
            logger.info(f"Postback: {data}")
            background_tasks.add_task(handle_approval_postback, data, event.reply_token)
            continue

        if not isinstance(event, MessageEvent):
            continue

        # LINEボイスメッセージ（audio）またはボイスメモファイル（file）
        is_audio = msg_type == "audio"
        is_audio_file = (
            msg_type == "file" and
            any(getattr(msg, "file_name", "").lower().endswith(ext) for ext in AUDIO_EXTENSIONS)
        )

        if is_audio or is_audio_file:
            user_id = event.source.user_id
            msg_id  = msg.id
            logger.info(f"Audio detected! user={user_id}, msg={msg_id}, type={msg_type}")
            background_tasks.add_task(_push, user_id, "🎙️ 音声を解析中...\n議事録ができたらお送りします")
            background_tasks.add_task(process_voice_to_minutes, msg_id, user_id)

        elif msg_type == "image":
            user_id = event.source.user_id
            msg_id  = msg.id
            logger.info(f"Image detected! user={user_id}, msg={msg_id}")
            background_tasks.add_task(_push, user_id, "🧾 レシートを読み取り中...")
            background_tasks.add_task(process_receipt, msg_id, user_id)

        elif msg_type == "text":
            user_id = event.source.user_id
            text = getattr(msg, "text", "")
            logger.info(f"Text message: user={user_id}, text={text[:50]}")
            background_tasks.add_task(process_text_message, text, user_id)

    return JSONResponse({"status": "ok"})


# ─────────────────────────────────────────
# 音声処理パイプライン
# ─────────────────────────────────────────

def process_voice_to_minutes(message_id: str, user_id: str):
    """音声ダウンロード → 文字起こし → 議事録生成 → LINE送信"""
    try:
        logger.info(f"Processing audio: {message_id}")

        # 1. 音声ダウンロード
        audio_path = _download_audio(message_id)

        # 2. Whisper で文字起こし
        transcript = _transcribe(audio_path)
        logger.info(f"Transcript ({len(transcript)}字): {transcript[:80]}...")

        # 3. Claude で議事録フォーマット
        minutes = _format_minutes(transcript)

        # 4. LINE に送信
        _push(user_id, f"📝 議事録\n\n{minutes}")

        # 5. 一時ファイル削除
        os.unlink(audio_path)
        logger.info("Done")

    except Exception as e:
        logger.error(f"Error: {e}", exc_info=True)
        _push(user_id, f"⚠️ エラーが発生しました\n{str(e)}")


SYSTEM_PROMPT = """あなたは澤田拓人専用のLINE秘書AIです。
澤田拓人について：建築設計事務所とAIコンサルとして独立。売上目標1000万円。
主な仕事は建築デザイン、AIコンサル、アプリ開発、現場監督。
note・Instagram・X（Twitter）でSNS発信中。

返答スタイル：
- LINEのチャットなので短く簡潔に
- 結論から先に
- 敬語不要、フランクに
- 箇条書きより会話調で"""

def process_text_message(text: str, user_id: str):
    """テキストメッセージをClaudeで処理して返信"""
    try:
        today = now_jst().strftime("%Y年%m月%d日 %H:%M")
        msg = claude_client.messages.create(
            model="claude-haiku-4-5-20251001",
            max_tokens=500,
            system=SYSTEM_PROMPT,
            messages=[{
                "role": "user",
                "content": f"[{today}]\n{text}"
            }]
        )
        reply = msg.content[0].text
        _push(user_id, reply)
    except Exception as e:
        logger.error(f"Text processing error: {e}", exc_info=True)
        _push(user_id, f"⚠️ エラーが発生しました\n{str(e)}")



def _download_audio(message_id: str) -> str:
    """LINE Content API から音声をダウンロード"""
    url = f"https://api-data.line.me/v2/bot/message/{message_id}/content"
    headers = {"Authorization": f"Bearer {LINE_TOKEN}"}

    with httpx.Client(timeout=30) as client:
        res = client.get(url, headers=headers)
        res.raise_for_status()

    tmp = tempfile.NamedTemporaryFile(suffix=".m4a", delete=False)
    tmp.write(res.content)
    tmp.close()
    return tmp.name


# Whisper API の1リクエスト上限は25MB。安全側で24MBを直送の境界にする。
_WHISPER_DIRECT_LIMIT = 24 * 1024 * 1024
_CHUNK_SECONDS = 600   # 24MB超のときは10分ごとに分割（16kHz mono/64k ≒ 5MB/chunk）
_MAX_CHUNKS = 36       # 安全上限（6時間分）


def _whisper_one(audio_path: str) -> str:
    """1ファイルをWhisperで起こす（25MB以内であること）"""
    with open(audio_path, "rb") as f:
        return openai_client.audio.transcriptions.create(
            model="whisper-1",
            file=f,
            language="ja",
            response_format="text",
        )


def _transcribe(audio_path: str) -> str:
    """OpenAI Whisper で日本語文字起こし。
    Whisperの25MB上限対策として、大きい音声(=長時間)は10分ごとに分割し、
    各チャンクを起こして連結する。30分は直送、1〜2時間は分割で通る。"""
    try:
        size = os.path.getsize(audio_path)
    except OSError:
        size = 0

    if size and size <= _WHISPER_DIRECT_LIMIT:
        return _whisper_one(audio_path)

    logger.info(f"Audio {size} bytes > 直送上限。分割して起こします。")
    tmpdir = tempfile.mkdtemp(prefix="whisper_chunks_")
    parts = []
    try:
        for i in range(_MAX_CHUNKS):
            start = i * _CHUNK_SECONDS
            out = os.path.join(tmpdir, f"chunk_{i:03d}.m4a")
            # -ss/-t で10分ずつ切り出し、16kHz mono AAC 64k に再エンコード（チャンクを小さく）
            cmd = [
                FFMPEG, "-y", "-loglevel", "error",
                "-ss", str(start), "-t", str(_CHUNK_SECONDS),
                "-i", audio_path,
                "-ac", "1", "-ar", "16000", "-c:a", "aac", "-b:a", "64k",
                out,
            ]
            subprocess.run(cmd, check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            # 範囲外(=元の長さを超えた)チャンクは中身が無く極小になる → そこで打ち切り
            if (not os.path.exists(out)) or os.path.getsize(out) < 2048:
                if os.path.exists(out):
                    os.remove(out)
                break
            parts.append(out)

        if not parts:
            # 分割に失敗したら最後の手段で直送を試みる
            return _whisper_one(audio_path)

        logger.info(f"{len(parts)}チャンクに分割。順に文字起こし中。")
        texts = []
        for idx, p in enumerate(parts, 1):
            texts.append(str(_whisper_one(p)).strip())
            logger.info(f"  chunk {idx}/{len(parts)} 完了")
        return "\n".join(t for t in texts if t)
    finally:
        for p in parts:
            try:
                os.remove(p)
            except OSError:
                pass
        try:
            os.rmdir(tmpdir)
        except OSError:
            pass


def _format_minutes(transcript: str) -> str:
    """Claude で議事録に整形（LINEのスマホ表示向け）"""
    today = now_jst().strftime("%Y年%m月%d日 %H:%M")

    msg = claude_client.messages.create(
        model="claude-haiku-4-5-20251001",
        max_tokens=1500,
        messages=[{
            "role": "user",
            "content": f"""以下の音声書き起こしを議事録にまとめてください。
LINEのスマホ画面で読みやすいよう、簡潔にまとめてください。

書き起こし：
{transcript}

出力形式（このまま使う）：
{today}

■ 決定事項
・（重要な決定を箇条書き。なければ「なし」）

■ TODO・アクション
・（誰が・何を・いつまでに。なければ「なし」）

■ 備考
・（重要な補足のみ。なければ省略）

余計な前置きなく、上記形式だけで回答してください。"""
        }]
    )
    return msg.content[0].text


# ─────────────────────────────────────────
# レシート処理パイプライン
# ─────────────────────────────────────────

GAS_WEBHOOK_URL = os.environ.get("GAS_WEBHOOK_URL", "").strip()

RECEIPT_PROMPT = """このレシート/領収書の画像から情報を読み取り、JSONのみで回答してください。

読み取れない項目はnullにしてください。金額は数値（円、カンマなし）。

勘定科目は以下から最適なものを選択（個人事業主・建築設計/AIコンサル/アプリ開発/現場監督業）：
消耗品費 / 旅費交通費 / 接待交際費 / 会議費 / 通信費 / 車両費 / 燃料費 /
新聞図書費 / 外注費 / 地代家賃 / 水道光熱費 / 修繕費 / 広告宣伝費 / 支払手数料 / 雑費

出力形式（JSONのみ、説明文なし）：
{
  "is_receipt": true,
  "date": "2026-07-02",
  "store": "店名",
  "total": 1234,
  "tax": 112,
  "category": "消耗品費",
  "payment": "現金 / クレジット / 電子マネー / 不明",
  "items": "主な購入品の要約（20字以内）",
  "confidence": "high / medium / low"
}

レシートや領収書でない画像の場合は {"is_receipt": false} のみ返してください。"""


def process_receipt(message_id: str, user_id: str):
    """レシート画像 → Claude Vision → スプレッドシート記帳 → LINE返信"""
    try:
        logger.info(f"Processing receipt: {message_id}")

        # 1. 画像ダウンロード
        image_bytes, media_type = _download_image(message_id)
        image_b64 = base64.standard_b64encode(image_bytes).decode("ascii")

        # 2. Claude Vision で読み取り
        data = _extract_receipt(image_b64, media_type)

        if not data.get("is_receipt"):
            _push(user_id, "🤔 レシートとして認識できませんでした。\n明るい場所で全体が写るように撮り直してみてください。")
            return

        # 3. スプレッドシートに記帳（GAS Webhook）
        if not GAS_WEBHOOK_URL:
            _push(user_id, "⚠️ スプレッドシート未設定（GAS_WEBHOOK_URL）\n読み取り結果:\n" + json.dumps(data, ensure_ascii=False, indent=1))
            return

        payload = {
            "date": data.get("date"),
            "store": data.get("store"),
            "total": data.get("total"),
            "tax": data.get("tax"),
            "category": data.get("category"),
            "payment": data.get("payment"),
            "items": data.get("items"),
            "confidence": data.get("confidence"),
            "image_base64": image_b64,
            "media_type": media_type,
        }
        with httpx.Client(timeout=60, follow_redirects=True) as client:
            res = client.post(GAS_WEBHOOK_URL, json=payload)
            res.raise_for_status()
            gas_result = res.json()

        # 4. LINE に確認メッセージ
        total = data.get("total")
        total_str = f"¥{total:,}" if isinstance(total, (int, float)) else "不明"
        note = "" if data.get("confidence") == "high" else "\n⚠️ 読み取り精度が低めです。シートを確認してください。"
        row = gas_result.get("row", "?")
        _push(
            user_id,
            f"✅ 記帳しました（{row}行目）\n\n"
            f"📅 {data.get('date') or '日付不明'}\n"
            f"🏪 {data.get('store') or '店名不明'}\n"
            f"💰 {total_str}\n"
            f"📂 {data.get('category') or '未分類'}\n"
            f"💳 {data.get('payment') or '不明'}"
            f"{note}"
        )
        logger.info(f"Receipt logged: {data.get('store')} {total}")

    except Exception as e:
        logger.error(f"Receipt error: {e}", exc_info=True)
        _push(user_id, f"⚠️ レシート処理でエラーが発生しました\n{str(e)}")


def _download_image(message_id: str) -> tuple[bytes, str]:
    """LINE Content API から画像をダウンロード"""
    url = f"https://api-data.line.me/v2/bot/message/{message_id}/content"
    headers = {"Authorization": f"Bearer {LINE_TOKEN}"}
    with httpx.Client(timeout=30) as client:
        res = client.get(url, headers=headers)
        res.raise_for_status()
    media_type = res.headers.get("Content-Type", "image/jpeg").split(";")[0]
    return res.content, media_type


def _extract_receipt(image_b64: str, media_type: str) -> dict:
    """Claude Vision でレシート情報を抽出"""
    msg = claude_client.messages.create(
        model="claude-haiku-4-5-20251001",
        max_tokens=500,
        messages=[{
            "role": "user",
            "content": [
                {
                    "type": "image",
                    "source": {
                        "type": "base64",
                        "media_type": media_type,
                        "data": image_b64,
                    },
                },
                {"type": "text", "text": RECEIPT_PROMPT},
            ],
        }],
    )
    text = msg.content[0].text.strip()
    # コードブロックで囲まれた場合に対応
    if text.startswith("```"):
        text = text.split("```")[1]
        if text.startswith("json"):
            text = text[4:]
    return json.loads(text.strip())


# ─────────────────────────────────────────
# LINE 送信ヘルパー
# ─────────────────────────────────────────

def handle_approval_postback(data: str, reply_token: str):
    """承認カード(LINEのFlex)のボタンを処理する。GASへ記録してトーク内に返信する。
    postbackにはGASのデプロイIDだけが入っており、URLはここで組み立てる。"""
    import re as _re
    import urllib.parse as _up
    try:
        params = dict(_up.parse_qsl(data))
        act = params.get("a", "")
        label = {"ok": "承認", "ng": "却下", "later": "あとで"}.get(act, "")
        gid = _re.sub(r"[^A-Za-z0-9_-]", "", params.get("g", ""))
        if not label or not gid or not params.get("d") or not params.get("n"):
            _reply(reply_token, "受け取れませんでした。チャットで番号を伝えてください。")
            return
        url = "https://script.google.com/macros/s/" + gid + "/exec"
        with httpx.Client(timeout=20, follow_redirects=True) as client:
            res = client.get(url, params={k: v for k, v in params.items() if k != "g"})
            res.raise_for_status()
        tail = ("明日に繰り越します。自動実行はされません。" if act == "later"
                else "次のバッチで実行し、承認待ちの状態欄を更新します。")
        _reply(reply_token, params.get("n", "") + "番を" + label + "しました" + "\n" + tail)
    except Exception as e:
        logger.error(f"approval postback error: {e}", exc_info=True)
        try:
            _reply(reply_token, "記録に失敗しました。チャットで番号を伝えてください。")
        except Exception:
            pass


def _reply(reply_token: str, text: str):
    with ApiClient(line_config) as api:
        MessagingApi(api).reply_message(
            ReplyMessageRequest(reply_token=reply_token, messages=[TextMessage(text=text)])
        )

def _broadcast(text: str):
    url = "https://api.line.me/v2/bot/message/broadcast"
    token = LINE_TOKEN.encode("ascii", errors="ignore").decode("ascii")
    headers = {"Authorization": f"Bearer {token}"}
    payload = {"messages": [{"type": "text", "text": text}]}
    with httpx.Client(timeout=30) as client:
        res = client.post(url, headers=headers, json=payload)
        res.raise_for_status()

def _push(user_id: str, text: str):
    url = "https://api.line.me/v2/bot/message/push"
    token = LINE_TOKEN.encode("ascii", errors="ignore").decode("ascii")
    headers = {"Authorization": f"Bearer {token}"}
    payload = {"to": user_id, "messages": [{"type": "text", "text": text}]}
    with httpx.Client(timeout=30) as client:
        res = client.post(url, headers=headers, json=payload)
        res.raise_for_status()


# ─────────────────────────────────────────
# 起動
# ─────────────────────────────────────────

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    logger.info(f"LINE秘書 起動中... port {port}")
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")
"""
LINE秘書 - ボイスメモ → 議事録サーバー
LINE音声メッセージ → Whisper文字起こし → Claude議事録 → LINE返信
LINEレシート画像 → Claude Vision読み取り → スプレッドシート記帳 → LINE返信
"""

import os
import base64
import tempfile
import logging
import json
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path

JST = ZoneInfo("Asia/Tokyo")

def now_jst() -> datetime:
    """日本時間の現在時刻（サーバーはUTCで動いているため必ずこれを使う）"""
    return datetime.now(JST)

import subprocess
import threading
import time

import imageio_ffmpeg
FFMPEG = imageio_ffmpeg.get_ffmpeg_exe()

import httpx
import openai
import anthropic
import uvicorn
from fastapi import FastAPI, Request, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse, FileResponse
from linebot.v3 import WebhookParser
from linebot.v3.messaging import (
    Configuration,
    ApiClient,
    MessagingApi,
    ReplyMessageRequest,
    PushMessageRequest,
    TextMessage,
)
from linebot.v3.webhooks import MessageEvent, AudioMessageContent, TextMessageContent, PostbackEvent
from linebot.v3.exceptions import InvalidSignatureError

# ─────────────────────────────────────────
# 設定読み込み
# ─────────────────────────────────────────

CONFIG_DIR = Path.home() / "Documents/Claude/Scheduled/config"

def load_env():
    env_file = CONFIG_DIR / "line_secretary.env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, val = line.split("=", 1)
                os.environ.setdefault(key.strip(), val.strip())

load_env()

# 環境変数優先、なければファイルから読む（ローカル用）
def _read_token():
    if os.environ.get("LINE_TOKEN"):
        return os.environ["LINE_TOKEN"].strip()
    token_file = CONFIG_DIR / "line_token.txt"
    if token_file.exists():
        return token_file.read_text().splitlines()[0].strip()
    return ""

LINE_TOKEN          = _read_token()
LINE_CHANNEL_SECRET = os.environ.get("LINE_CHANNEL_SECRET", "")
OPENAI_API_KEY      = os.environ.get("OPENAI_API_KEY", "")
ANTHROPIC_API_KEY   = os.environ.get("ANTHROPIC_API_KEY", "")
NOTIFY_KEY          = os.environ.get("NOTIFY_KEY", "").strip()
LINE_USER_ID        = os.environ.get("LINE_USER_ID", "").strip()
RAILWAY_DOMAIN      = os.environ.get("RAILWAY_PUBLIC_DOMAIN", "").strip()
MAC_SERVER_URL      = os.environ.get("MAC_SERVER_URL", "").strip().rstrip("/")


# ─────────────────────────────────────────
# クライアント初期化
# ─────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(),
        *([logging.FileHandler(CONFIG_DIR / "line_secretary.log")]
          if CONFIG_DIR.exists() else []),
    ]
)
logger = logging.getLogger(__name__)

line_config = Configuration(access_token=LINE_TOKEN)
parser = WebhookParser(LINE_CHANNEL_SECRET)
openai_client = openai.OpenAI(api_key=OPENAI_API_KEY)
claude_client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)

app = FastAPI(title="LINE秘書")

# ─────────────────────────────────────────
# Webhook エンドポイント
# ─────────────────────────────────────────

@app.get("/")
def health():
    return {"status": "LINE秘書 稼働中 🤖", "time": now_jst().isoformat(),
            "features": ["approval-postback-v1"]}


@app.get("/notify")
def notify(key: str = "", text: str = ""):
    """スケジュールタスク等からのLINE通知中継（GET）。
    実行環境からLINE APIへ直接アクセスできないため、このサーバーが中継する。"""
    if not NOTIFY_KEY or key != NOTIFY_KEY:
        raise HTTPException(status_code=403, detail="invalid key")
    if not text.strip():
        raise HTTPException(status_code=400, detail="text required")
    if not LINE_USER_ID:
        raise HTTPException(status_code=500, detail="LINE_USER_ID not set")
    _push(LINE_USER_ID, text[:4900])
    logger.info(f"Notify sent ({len(text)} chars)")
    return {"status": "sent"}


@app.get("/job/transcribe")
def job_transcribe(background_tasks: BackgroundTasks, key: str = "", name: str = ""):
    """リポジトリ同梱の音声ファイル（transcribe_queue/）をWhisperで文字起こし（非同期）"""
    if not NOTIFY_KEY or key != NOTIFY_KEY:
        raise HTTPException(status_code=403, detail="invalid key")
    audio = Path(__file__).parent / "transcribe_queue" / name
    if not audio.exists():
        raise HTTPException(status_code=404, detail=f"not found: {name}")
    background_tasks.add_task(_transcribe_to_tmp, audio)
    return {"status": "started", "file": name}


def _transcribe_to_tmp(audio_path: Path):
    out = Path("/tmp") / (audio_path.stem + ".txt")
    try:
        logger.info(f"Transcribing: {audio_path.name}")
        text = _transcribe(str(audio_path))  # 24MB超は自動で分割して起こす
        out.write_text(text)
        logger.info(f"Transcribed: {len(text)} chars")
    except Exception as e:
        out.write_text(f"ERROR: {e}")
        logger.error(f"Transcribe error: {e}", exc_info=True)


@app.get("/job/result")
def job_result(key: str = "", name: str = ""):
    """文字起こし結果の取得"""
    if not NOTIFY_KEY or key != NOTIFY_KEY:
        raise HTTPException(status_code=403, detail="invalid key")
    out = Path("/tmp") / (Path(name).stem + ".txt")
    if not out.exists():
        return {"status": "processing"}
    return {"status": "done", "text": out.read_text()}


JARVIS_FORWARD_URL = os.environ.get("JARVIS_FORWARD_URL", "").strip()
_jarvis_test = {"on": False}   # 澤田さんが「テストモード」と送ると、本人のメッセージも受付へ回して試せる


def _forward_to_jarvis(destination: str, raw_events: list, test: bool = False):
    """澤田さん以外（協力業者さん）からのイベントを JARVIS 協力業者受付（GAS）へそのまま転送する"""
    try:
        with httpx.Client(timeout=300, follow_redirects=True) as client:
            client.post(JARVIS_FORWARD_URL, json={"destination": destination, "events": raw_events, "jarvisTest": test})
        logger.info(f"Forwarded {len(raw_events)} event(s) to JARVIS")
    except Exception as e:
        logger.error(f"JARVIS forward error: {e}", exc_info=True)


def _is_test_toggle(e: dict) -> bool:
    return ((e.get("message") or {}).get("text") or "").strip() == "テストモード"


@app.post("/webhook")
async def webhook(request: Request, background_tasks: BackgroundTasks):
    signature = request.headers.get("X-Line-Signature", "")
    body = await request.body()

    try:
        events = parser.parse(body.decode("utf-8"), signature)
    except InvalidSignatureError:
        logger.warning("Invalid signature")
        raise HTTPException(status_code=400, detail="Invalid signature")

    # 振り分け：澤田さん本人（LINE_USER_ID）以外のイベントは JARVIS 受付へ回す。
    # LINE_USER_ID か JARVIS_FORWARD_URL が未設定なら、従来どおり全部ここで処理する。
    if LINE_USER_ID and JARVIS_FORWARD_URL:
        raw = json.loads(body.decode("utf-8"))
        raw_events = raw.get("events", [])
        dest = raw.get("destination", "")
        mine = [e for e in raw_events if (e.get("source") or {}).get("userId") == LINE_USER_ID]
        others = [e for e in raw_events if (e.get("source") or {}).get("userId") != LINE_USER_ID]
        if any(_is_test_toggle(e) for e in mine):
            _jarvis_test["on"] = not _jarvis_test["on"]
            background_tasks.add_task(_push, LINE_USER_ID,
                "テストモードにしました。澤田さんのメッセージも協力業者の受付に回します（もう一度「テストモード」で解除）。"
                if _jarvis_test["on"] else "テストモードを解除しました。")
            mine = [e for e in mine if not _is_test_toggle(e)]
        if others:
            background_tasks.add_task(_forward_to_jarvis, dest, others)
        if _jarvis_test["on"]:
            if mine:
                background_tasks.add_task(_forward_to_jarvis, dest, mine, True)
            events = []
        else:
            events = [ev for ev in events
                      if getattr(getattr(ev, "source", None), "user_id", None) == LINE_USER_ID
                      and (getattr(getattr(ev, "message", None), "text", "") or "").strip() != "テストモード"]

    AUDIO_EXTENSIONS = {".m4a", ".mp3", ".wav", ".aac", ".ogg", ".flac", ".mp4"}

    for event in events:
        msg = getattr(event, "message", None)
        msg_type = getattr(msg, "type", "N/A")
        logger.info(f"Event: {type(event).__name__}, msg_type: {msg_type}")

        if isinstance(event, PostbackEvent):
            data = getattr(getattr(event, "postback", None), "data", "") or ""
            logger.info(f"Postback: {data}")
            background_tasks.add_task(handle_approval_postback, data, event.reply_token)
            continue

        if not isinstance(event, MessageEvent):
            continue

        # LINEボイスメッセージ（audio）またはボイスメモファイル（file）
        is_audio = msg_type == "audio"
        is_audio_file = (
            msg_type == "file" and
            any(getattr(msg, "file_name", "").lower().endswith(ext) for ext in AUDIO_EXTENSIONS)
        )

        if is_audio or is_audio_file:
            user_id = event.source.user_id
            msg_id  = msg.id
            logger.info(f"Audio detected! user={user_id}, msg={msg_id}, type={msg_type}")
            background_tasks.add_task(_push, user_id, "🎙️ 音声を解析中...\n議事録ができたらお送りします")
            background_tasks.add_task(process_voice_to_minutes, msg_id, user_id)

        elif msg_type == "image":
            user_id = event.source.user_id
            msg_id  = msg.id
            logger.info(f"Image detected! user={user_id}, msg={msg_id}")
            background_tasks.add_task(_push, user_id, "🧾 レシートを読み取り中...")
            background_tasks.add_task(process_receipt, msg_id, user_id)

        elif msg_type == "text":
            user_id = event.source.user_id
            text = getattr(msg, "text", "")
            logger.info(f"Text message: user={user_id}, text={text[:50]}")
            background_tasks.add_task(process_text_message, text, user_id)

    return JSONResponse({"status": "ok"})


# ─────────────────────────────────────────
# 音声処理パイプライン
# ─────────────────────────────────────────

def process_voice_to_minutes(message_id: str, user_id: str):
    """音声ダウンロード → 文字起こし → 議事録生成 → LINE送信"""
    try:
        logger.info(f"Processing audio: {message_id}")

        # 1. 音声ダウンロード
        audio_path = _download_audio(message_id)

        # 2. Whisper で文字起こし
        transcript = _transcribe(audio_path)
        logger.info(f"Transcript ({len(transcript)}字): {transcript[:80]}...")

        # 3. Claude で議事録フォーマット
        minutes = _format_minutes(transcript)

        # 4. LINE に送信
        _push(user_id, f"📝 議事録\n\n{minutes}")

        # 5. 一時ファイル削除
        os.unlink(audio_path)
        logger.info("Done")

    except Exception as e:
        logger.error(f"Error: {e}", exc_info=True)
        _push(user_id, f"⚠️ エラーが発生しました\n{str(e)}")


SYSTEM_PROMPT = """あなたは澤田拓人専用のLINE秘書AIです。
澤田拓人について：建築設計事務所とAIコンサルとして独立。売上目標1000万円。
主な仕事は建築デザイン、AIコンサル、アプリ開発、現場監督。
note・Instagram・X（Twitter）でSNS発信中。

返答スタイル：
- LINEのチャットなので短く簡潔に
- 結論から先に
- 敬語不要、フランクに
- 箇条書きより会話調で"""

def process_text_message(text: str, user_id: str):
    """テキストメッセージをClaudeで処理して返信"""
    try:
        today = now_jst().strftime("%Y年%m月%d日 %H:%M")
        msg = claude_client.messages.create(
            model="claude-haiku-4-5-20251001",
            max_tokens=500,
            system=SYSTEM_PROMPT,
            messages=[{
                "role": "user",
                "content": f"[{today}]\n{text}"
            }]
        )
        reply = msg.content[0].text
        _push(user_id, reply)
    except Exception as e:
        logger.error(f"Text processing error: {e}", exc_info=True)
        _push(user_id, f"⚠️ エラーが発生しました\n{str(e)}")



def _download_audio(message_id: str) -> str:
    """LINE Content API から音声をダウンロード"""
    url = f"https://api-data.line.me/v2/bot/message/{message_id}/content"
    headers = {"Authorization": f"Bearer {LINE_TOKEN}"}

    with httpx.Client(timeout=30) as client:
        res = client.get(url, headers=headers)
        res.raise_for_status()

    tmp = tempfile.NamedTemporaryFile(suffix=".m4a", delete=False)
    tmp.write(res.content)
    tmp.close()
    return tmp.name


# Whisper API の1リクエスト上限は25MB。安全側で24MBを直送の境界にする。
_WHISPER_DIRECT_LIMIT = 24 * 1024 * 1024
_CHUNK_SECONDS = 600   # 24MB超のときは10分ごとに分割（16kHz mono/64k ≒ 5MB/chunk）
_MAX_CHUNKS = 36       # 安全上限（6時間分）


def _whisper_one(audio_path: str) -> str:
    """1ファイルをWhisperで起こす（25MB以内であること）"""
    with open(audio_path, "rb") as f:
        return openai_client.audio.transcriptions.create(
            model="whisper-1",
            file=f,
            language="ja",
            response_format="text",
        )


def _transcribe(audio_path: str) -> str:
    """OpenAI Whisper で日本語文字起こし。
    Whisperの25MB上限対策として、大きい音声(=長時間)は10分ごとに分割し、
    各チャンクを起こして連結する。30分は直送、1〜2時間は分割で通る。"""
    try:
        size = os.path.getsize(audio_path)
    except OSError:
        size = 0

    if size and size <= _WHISPER_DIRECT_LIMIT:
        return _whisper_one(audio_path)

    logger.info(f"Audio {size} bytes > 直送上限。分割して起こします。")
    tmpdir = tempfile.mkdtemp(prefix="whisper_chunks_")
    parts = []
    try:
        for i in range(_MAX_CHUNKS):
            start = i * _CHUNK_SECONDS
            out = os.path.join(tmpdir, f"chunk_{i:03d}.m4a")
            # -ss/-t で10分ずつ切り出し、16kHz mono AAC 64k に再エンコード（チャンクを小さく）
            cmd = [
                FFMPEG, "-y", "-loglevel", "error",
                "-ss", str(start), "-t", str(_CHUNK_SECONDS),
                "-i", audio_path,
                "-ac", "1", "-ar", "16000", "-c:a", "aac", "-b:a", "64k",
                out,
            ]
            subprocess.run(cmd, check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            # 範囲外(=元の長さを超えた)チャンクは中身が無く極小になる → そこで打ち切り
            if (not os.path.exists(out)) or os.path.getsize(out) < 2048:
                if os.path.exists(out):
                    os.remove(out)
                break
            parts.append(out)

        if not parts:
            # 分割に失敗したら最後の手段で直送を試みる
            return _whisper_one(audio_path)

        logger.info(f"{len(parts)}チャンクに分割。順に文字起こし中。")
        texts = []
        for idx, p in enumerate(parts, 1):
            texts.append(str(_whisper_one(p)).strip())
            logger.info(f"  chunk {idx}/{len(parts)} 完了")
        return "\n".join(t for t in texts if t)
    finally:
        for p in parts:
            try:
                os.remove(p)
            except OSError:
                pass
        try:
            os.rmdir(tmpdir)
        except OSError:
            pass


def _format_minutes(transcript: str) -> str:
    """Claude で議事録に整形（LINEのスマホ表示向け）"""
    today = now_jst().strftime("%Y年%m月%d日 %H:%M")

    msg = claude_client.messages.create(
        model="claude-haiku-4-5-20251001",
        max_tokens=1500,
        messages=[{
            "role": "user",
            "content": f"""以下の音声書き起こしを議事録にまとめてください。
LINEのスマホ画面で読みやすいよう、簡潔にまとめてください。

書き起こし：
{transcript}

出力形式（このまま使う）：
{today}

■ 決定事項
・（重要な決定を箇条書き。なければ「なし」）

■ TODO・アクション
・（誰が・何を・いつまでに。なければ「なし」）

■ 備考
・（重要な補足のみ。なければ省略）

余計な前置きなく、上記形式だけで回答してください。"""
        }]
    )
    return msg.content[0].text


# ─────────────────────────────────────────
# レシート処理パイプライン
# ─────────────────────────────────────────

GAS_WEBHOOK_URL = os.environ.get("GAS_WEBHOOK_URL", "").strip()

RECEIPT_PROMPT = """このレシート/領収書の画像から情報を読み取り、JSONのみで回答してください。

読み取れない項目はnullにしてください。金額は数値（円、カンマなし）。

勘定科目は以下から最適なものを選択（個人事業主・建築設計/AIコンサル/アプリ開発/現場監督業）：
消耗品費 / 旅費交通費 / 接待交際費 / 会議費 / 通信費 / 車両費 / 燃料費 /
新聞図書費 / 外注費 / 地代家賃 / 水道光熱費 / 修繕費 / 広告宣伝費 / 支払手数料 / 雑費

出力形式（JSONのみ、説明文なし）：
{
  "is_receipt": true,
  "date": "2026-07-02",
  "store": "店名",
  "total": 1234,
  "tax": 112,
  "category": "消耗品費",
  "payment": "現金 / クレジット / 電子マネー / 不明",
  "items": "主な購入品の要約（20字以内）",
  "confidence": "high / medium / low"
}

レシートや領収書でない画像の場合は {"is_receipt": false} のみ返してください。"""


def process_receipt(message_id: str, user_id: str):
    """レシート画像 → Claude Vision → スプレッドシート記帳 → LINE返信"""
    try:
        logger.info(f"Processing receipt: {message_id}")

        # 1. 画像ダウンロード
        image_bytes, media_type = _download_image(message_id)
        image_b64 = base64.standard_b64encode(image_bytes).decode("ascii")

        # 2. Claude Vision で読み取り
        data = _extract_receipt(image_b64, media_type)

        if not data.get("is_receipt"):
            _push(user_id, "🤔 レシートとして認識できませんでした。\n明るい場所で全体が写るように撮り直してみてください。")
            return

        # 3. スプレッドシートに記帳（GAS Webhook）
        if not GAS_WEBHOOK_URL:
            _push(user_id, "⚠️ スプレッドシート未設定（GAS_WEBHOOK_URL）\n読み取り結果:\n" + json.dumps(data, ensure_ascii=False, indent=1))
            return

        payload = {
            "date": data.get("date"),
            "store": data.get("store"),
            "total": data.get("total"),
            "tax": data.get("tax"),
            "category": data.get("category"),
            "payment": data.get("payment"),
            "items": data.get("items"),
            "confidence": data.get("confidence"),
            "image_base64": image_b64,
            "media_type": media_type,
        }
        with httpx.Client(timeout=60, follow_redirects=True) as client:
            res = client.post(GAS_WEBHOOK_URL, json=payload)
            res.raise_for_status()
            gas_result = res.json()

        # 4. LINE に確認メッセージ
        total = data.get("total")
        total_str = f"¥{total:,}" if isinstance(total, (int, float)) else "不明"
        note = "" if data.get("confidence") == "high" else "\n⚠️ 読み取り精度が低めです。シートを確認してください。"
        row = gas_result.get("row", "?")
        _push(
            user_id,
            f"✅ 記帳しました（{row}行目）\n\n"
            f"📅 {data.get('date') or '日付不明'}\n"
            f"🏪 {data.get('store') or '店名不明'}\n"
            f"💰 {total_str}\n"
            f"📂 {data.get('category') or '未分類'}\n"
            f"💳 {data.get('payment') or '不明'}"
            f"{note}"
        )
        logger.info(f"Receipt logged: {data.get('store')} {total}")

    except Exception as e:
        logger.error(f"Receipt error: {e}", exc_info=True)
        _push(user_id, f"⚠️ レシート処理でエラーが発生しました\n{str(e)}")


def _download_image(message_id: str) -> tuple[bytes, str]:
    """LINE Content API から画像をダウンロード"""
    url = f"https://api-data.line.me/v2/bot/message/{message_id}/content"
    headers = {"Authorization": f"Bearer {LINE_TOKEN}"}
    with httpx.Client(timeout=30) as client:
        res = client.get(url, headers=headers)
        res.raise_for_status()
    media_type = res.headers.get("Content-Type", "image/jpeg").split(";")[0]
    return res.content, media_type


def _extract_receipt(image_b64: str, media_type: str) -> dict:
    """Claude Vision でレシート情報を抽出"""
    msg = claude_client.messages.create(
        model="claude-haiku-4-5-20251001",
        max_tokens=500,
        messages=[{
            "role": "user",
            "content": [
                {
                    "type": "image",
                    "source": {
                        "type": "base64",
                        "media_type": media_type,
                        "data": image_b64,
                    },
                },
                {"type": "text", "text": RECEIPT_PROMPT},
            ],
        }],
    )
    text = msg.content[0].text.strip()
    # コードブロックで囲まれた場合に対応
    if text.startswith("```"):
        text = text.split("```")[1]
        if text.startswith("json"):
            text = text[4:]
    return json.loads(text.strip())


# ─────────────────────────────────────────
# LINE 送信ヘルパー
# ─────────────────────────────────────────

def handle_approval_postback(data: str, reply_token: str):
    """承認カード(LINEのFlex)のボタンを処理する。GASへ記録してトーク内に返信する。
    postbackにはGASのデプロイIDだけが入っており、URLはここで組み立てる。"""
    import re as _re
    import urllib.parse as _up
    try:
        params = dict(_up.parse_qsl(data))
        act = params.get("a", "")
        label = {"ok": "承認", "ng": "却下", "later": "あとで"}.get(act, "")
        gid = _re.sub(r"[^A-Za-z0-9_-]", "", params.get("g", ""))
        if not label or not gid or not params.get("d") or not params.get("n"):
            _reply(reply_token, "受け取れませんでした。チャットで番号を伝えてください。")
            return
        url = "https://script.google.com/macros/s/" + gid + "/exec"
        with httpx.Client(timeout=20, follow_redirects=True) as client:
            res = client.get(url, params={k: v for k, v in params.items() if k != "g"})
            res.raise_for_status()
        tail = ("明日に繰り越します。自動実行はされません。" if act == "later"
                else "次のバッチで実行し、承認待ちの状態欄を更新します。")
        _reply(reply_token, params.get("n", "") + "番を" + label + "しました" + "\n" + tail)
    except Exception as e:
        logger.error(f"approval postback error: {e}", exc_info=True)
        try:
            _reply(reply_token, "記録に失敗しました。チャットで番号を伝えてください。")
        except Exception:
            pass


def _reply(reply_token: str, text: str):
    with ApiClient(line_config) as api:
        MessagingApi(api).reply_message(
            ReplyMessageRequest(reply_token=reply_token, messages=[TextMessage(text=text)])
        )

def _broadcast(text: str):
    url = "https://api.line.me/v2/bot/message/broadcast"
    token = LINE_TOKEN.encode("ascii", errors="ignore").decode("ascii")
    headers = {"Authorization": f"Bearer {token}"}
    payload = {"messages": [{"type": "text", "text": text}]}
    with httpx.Client(timeout=30) as client:
        res = client.post(url, headers=headers, json=payload)
        res.raise_for_status()

def _push(user_id: str, text: str):
    url = "https://api.line.me/v2/bot/message/push"
    token = LINE_TOKEN.encode("ascii", errors="ignore").decode("ascii")
    headers = {"Authorization": f"Bearer {token}"}
    payload = {"to": user_id, "messages": [{"type": "text", "text": text}]}
    with httpx.Client(timeout=30) as client:
        res = client.post(url, headers=headers, json=payload)
        res.raise_for_status()


# ─────────────────────────────────────────
# 起動
# ─────────────────────────────────────────

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    logger.info(f"LINE秘書 起動中... port {port}")
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")
"""
LINE秘書 - ボイスメモ → 議事録サーバー
LINE音声メッセージ → Whisper文字起こし → Claude議事録 → LINE返信
LINEレシート画像 → Claude Vision読み取り → スプレッドシート記帳 → LINE返信
"""

import os
import base64
import tempfile
import logging
import json
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path

JST = ZoneInfo("Asia/Tokyo")

def now_jst() -> datetime:
    """日本時間の現在時刻（サーバーはUTCで動いているため必ずこれを使う）"""
    return datetime.now(JST)

import subprocess
import threading
import time

import imageio_ffmpeg
FFMPEG = imageio_ffmpeg.get_ffmpeg_exe()

import httpx
import openai
import anthropic
import uvicorn
from fastapi import FastAPI, Request, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse, FileResponse
from linebot.v3 import WebhookParser
from linebot.v3.messaging import (
    Configuration,
    ApiClient,
    MessagingApi,
    ReplyMessageRequest,
    PushMessageRequest,
    TextMessage,
)
from linebot.v3.webhooks import MessageEvent, AudioMessageContent, TextMessageContent
from linebot.v3.exceptions import InvalidSignatureError

# ─────────────────────────────────────────
# 設定読み込み
# ─────────────────────────────────────────

CONFIG_DIR = Path.home() / "Documents/Claude/Scheduled/config"

def load_env():
    env_file = CONFIG_DIR / "line_secretary.env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, val = line.split("=", 1)
                os.environ.setdefault(key.strip(), val.strip())

load_env()

# 環境変数優先、なければファイルから読む（ローカル用）
def _read_token():
    if os.environ.get("LINE_TOKEN"):
        return os.environ["LINE_TOKEN"].strip()
    token_file = CONFIG_DIR / "line_token.txt"
    if token_file.exists():
        return token_file.read_text().splitlines()[0].strip()
    return ""

LINE_TOKEN          = _read_token()
LINE_CHANNEL_SECRET = os.environ.get("LINE_CHANNEL_SECRET", "")
OPENAI_API_KEY      = os.environ.get("OPENAI_API_KEY", "")
ANTHROPIC_API_KEY   = os.environ.get("ANTHROPIC_API_KEY", "")
NOTIFY_KEY          = os.environ.get("NOTIFY_KEY", "").strip()
LINE_USER_ID        = os.environ.get("LINE_USER_ID", "").strip()
RAILWAY_DOMAIN      = os.environ.get("RAILWAY_PUBLIC_DOMAIN", "").strip()
MAC_SERVER_URL      = os.environ.get("MAC_SERVER_URL", "").strip().rstrip("/")


# ─────────────────────────────────────────
# クライアント初期化
# ─────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(),
        *([logging.FileHandler(CONFIG_DIR / "line_secretary.log")]
          if CONFIG_DIR.exists() else []),
    ]
)
logger = logging.getLogger(__name__)

line_config = Configuration(access_token=LINE_TOKEN)
parser = WebhookParser(LINE_CHANNEL_SECRET)
openai_client = openai.OpenAI(api_key=OPENAI_API_KEY)
claude_client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)

app = FastAPI(title="LINE秘書")

# ─────────────────────────────────────────
# Webhook エンドポイント
# ─────────────────────────────────────────

@app.get("/")
def health():
    return {"status": "LINE秘書 稼働中 🤖", "time": now_jst().isoformat()}


@app.get("/notify")
def notify(key: str = "", text: str = ""):
    """スケジュールタスク等からのLINE通知中継（GET）。
    実行環境からLINE APIへ直接アクセスできないため、このサーバーが中継する。"""
    if not NOTIFY_KEY or key != NOTIFY_KEY:
        raise HTTPException(status_code=403, detail="invalid key")
    if not text.strip():
        raise HTTPException(status_code=400, detail="text required")
    if not LINE_USER_ID:
        raise HTTPException(status_code=500, detail="LINE_USER_ID not set")
    _push(LINE_USER_ID, text[:4900])
    logger.info(f"Notify sent ({len(text)} chars)")
    return {"status": "sent"}


@app.get("/job/transcribe")
def job_transcribe(background_tasks: BackgroundTasks, key: str = "", name: str = ""):
    """リポジトリ同梱の音声ファイル（transcribe_queue/）をWhisperで文字起こし（非同期）"""
    if not NOTIFY_KEY or key != NOTIFY_KEY:
        raise HTTPException(status_code=403, detail="invalid key")
    audio = Path(__file__).parent / "transcribe_queue" / name
    if not audio.exists():
        raise HTTPException(status_code=404, detail=f"not found: {name}")
    background_tasks.add_task(_transcribe_to_tmp, audio)
    return {"status": "started", "file": name}


def _transcribe_to_tmp(audio_path: Path):
    out = Path("/tmp") / (audio_path.stem + ".txt")
    try:
        logger.info(f"Transcribing: {audio_path.name}")
        text = _transcribe(str(audio_path))  # 24MB超は自動で分割して起こす
        out.write_text(text)
        logger.info(f"Transcribed: {len(text)} chars")
    except Exception as e:
        out.write_text(f"ERROR: {e}")
        logger.error(f"Transcribe error: {e}", exc_info=True)


@app.get("/job/result")
def job_result(key: str = "", name: str = ""):
    """文字起こし結果の取得"""
    if not NOTIFY_KEY or key != NOTIFY_KEY:
        raise HTTPException(status_code=403, detail="invalid key")
    out = Path("/tmp") / (Path(name).stem + ".txt")
    if not out.exists():
        return {"status": "processing"}
    return {"status": "done", "text": out.read_text()}


JARVIS_FORWARD_URL = os.environ.get("JARVIS_FORWARD_URL", "").strip()
_jarvis_test = {"on": False}   # 澤田さんが「テストモード」と送ると、本人のメッセージも受付へ回して試せる


def _forward_to_jarvis(destination: str, raw_events: list, test: bool = False):
    """澤田さん以外（協力業者さん）からのイベントを JARVIS 協力業者受付（GAS）へそのまま転送する"""
    try:
        with httpx.Client(timeout=300, follow_redirects=True) as client:
            client.post(JARVIS_FORWARD_URL, json={"destination": destination, "events": raw_events, "jarvisTest": test})
        logger.info(f"Forwarded {len(raw_events)} event(s) to JARVIS")
    except Exception as e:
        logger.error(f"JARVIS forward error: {e}", exc_info=True)


def _is_test_toggle(e: dict) -> bool:
    return ((e.get("message") or {}).get("text") or "").strip() == "テストモード"


@app.post("/webhook")
async def webhook(request: Request, background_tasks: BackgroundTasks):
    signature = request.headers.get("X-Line-Signature", "")
    body = await request.body()

    try:
        events = parser.parse(body.decode("utf-8"), signature)
    except InvalidSignatureError:
        logger.warning("Invalid signature")
        raise HTTPException(status_code=400, detail="Invalid signature")

    # 振り分け：澤田さん本人（LINE_USER_ID）以外のイベントは JARVIS 受付へ回す。
    # LINE_USER_ID か JARVIS_FORWARD_URL が未設定なら、従来どおり全部ここで処理する。
    if LINE_USER_ID and JARVIS_FORWARD_URL:
        raw = json.loads(body.decode("utf-8"))
        raw_events = raw.get("events", [])
        dest = raw.get("destination", "")
        mine = [e for e in raw_events if (e.get("source") or {}).get("userId") == LINE_USER_ID]
        others = [e for e in raw_events if (e.get("source") or {}).get("userId") != LINE_USER_ID]
        if any(_is_test_toggle(e) for e in mine):
            _jarvis_test["on"] = not _jarvis_test["on"]
            background_tasks.add_task(_push, LINE_USER_ID,
                "テストモードにしました。澤田さんのメッセージも協力業者の受付に回します（もう一度「テストモード」で解除）。"
                if _jarvis_test["on"] else "テストモードを解除しました。")
            mine = [e for e in mine if not _is_test_toggle(e)]
        if others:
            background_tasks.add_task(_forward_to_jarvis, dest, others)
        if _jarvis_test["on"]:
            if mine:
                background_tasks.add_task(_forward_to_jarvis, dest, mine, True)
            events = []
        else:
            events = [ev for ev in events
                      if getattr(getattr(ev, "source", None), "user_id", None) == LINE_USER_ID
                      and (getattr(getattr(ev, "message", None), "text", "") or "").strip() != "テストモード"]

    AUDIO_EXTENSIONS = {".m4a", ".mp3", ".wav", ".aac", ".ogg", ".flac", ".mp4"}

    for event in events:
        msg = getattr(event, "message", None)
        msg_type = getattr(msg, "type", "N/A")
        logger.info(f"Event: {type(event).__name__}, msg_type: {msg_type}")

        if not isinstance(event, MessageEvent):
            continue

        # LINEボイスメッセージ（audio）またはボイスメモファイル（file）
        is_audio = msg_type == "audio"
        is_audio_file = (
            msg_type == "file" and
            any(getattr(msg, "file_name", "").lower().endswith(ext) for ext in AUDIO_EXTENSIONS)
        )

        if is_audio or is_audio_file:
            user_id = event.source.user_id
            msg_id  = msg.id
            logger.info(f"Audio detected! user={user_id}, msg={msg_id}, type={msg_type}")
            background_tasks.add_task(_push, user_id, "🎙️ 音声を解析中...\n議事録ができたらお送りします")
            background_tasks.add_task(process_voice_to_minutes, msg_id, user_id)

        elif msg_type == "image":
            user_id = event.source.user_id
            msg_id  = msg.id
            logger.info(f"Image detected! user={user_id}, msg={msg_id}")
            background_tasks.add_task(_push, user_id, "🧾 レシートを読み取り中...")
            background_tasks.add_task(process_receipt, msg_id, user_id)

        elif msg_type == "text":
            user_id = event.source.user_id
            text = getattr(msg, "text", "")
            logger.info(f"Text message: user={user_id}, text={text[:50]}")
            background_tasks.add_task(process_text_message, text, user_id)

    return JSONResponse({"status": "ok"})


# ─────────────────────────────────────────
# 音声処理パイプライン
# ─────────────────────────────────────────

def process_voice_to_minutes(message_id: str, user_id: str):
    """音声ダウンロード → 文字起こし → 議事録生成 → LINE送信"""
    try:
        logger.info(f"Processing audio: {message_id}")

        # 1. 音声ダウンロード
        audio_path = _download_audio(message_id)

        # 2. Whisper で文字起こし
        transcript = _transcribe(audio_path)
        logger.info(f"Transcript ({len(transcript)}字): {transcript[:80]}...")

        # 3. Claude で議事録フォーマット
        minutes = _format_minutes(transcript)

        # 4. LINE に送信
        _push(user_id, f"📝 議事録\n\n{minutes}")

        # 5. 一時ファイル削除
        os.unlink(audio_path)
        logger.info("Done")

    except Exception as e:
        logger.error(f"Error: {e}", exc_info=True)
        _push(user_id, f"⚠️ エラーが発生しました\n{str(e)}")


SYSTEM_PROMPT = """あなたは澤田拓人専用のLINE秘書AIです。
澤田拓人について：建築設計事務所とAIコンサルとして独立。売上目標1000万円。
主な仕事は建築デザイン、AIコンサル、アプリ開発、現場監督。
note・Instagram・X（Twitter）でSNS発信中。

返答スタイル：
- LINEのチャットなので短く簡潔に
- 結論から先に
- 敬語不要、フランクに
- 箇条書きより会話調で"""

def process_text_message(text: str, user_id: str):
    """テキストメッセージをClaudeで処理して返信"""
    try:
        today = now_jst().strftime("%Y年%m月%d日 %H:%M")
        msg = claude_client.messages.create(
            model="claude-haiku-4-5-20251001",
            max_tokens=500,
            system=SYSTEM_PROMPT,
            messages=[{
                "role": "user",
                "content": f"[{today}]\n{text}"
            }]
        )
        reply = msg.content[0].text
        _push(user_id, reply)
    except Exception as e:
        logger.error(f"Text processing error: {e}", exc_info=True)
        _push(user_id, f"⚠️ エラーが発生しました\n{str(e)}")



def _download_audio(message_id: str) -> str:
    """LINE Content API から音声をダウンロード"""
    url = f"https://api-data.line.me/v2/bot/message/{message_id}/content"
    headers = {"Authorization": f"Bearer {LINE_TOKEN}"}

    with httpx.Client(timeout=30) as client:
        res = client.get(url, headers=headers)
        res.raise_for_status()

    tmp = tempfile.NamedTemporaryFile(suffix=".m4a", delete=False)
    tmp.write(res.content)
    tmp.close()
    return tmp.name


# Whisper API の1リクエスト上限は25MB。安全側で24MBを直送の境界にする。
_WHISPER_DIRECT_LIMIT = 24 * 1024 * 1024
_CHUNK_SECONDS = 600   # 24MB超のときは10分ごとに分割（16kHz mono/64k ≒ 5MB/chunk）
_MAX_CHUNKS = 36       # 安全上限（6時間分）


def _whisper_one(audio_path: str) -> str:
    """1ファイルをWhisperで起こす（25MB以内であること）"""
    with open(audio_path, "rb") as f:
        return openai_client.audio.transcriptions.create(
            model="whisper-1",
            file=f,
            language="ja",
            response_format="text",
        )


def _transcribe(audio_path: str) -> str:
    """OpenAI Whisper で日本語文字起こし。
    Whisperの25MB上限対策として、大きい音声(=長時間)は10分ごとに分割し、
    各チャンクを起こして連結する。30分は直送、1〜2時間は分割で通る。"""
    try:
        size = os.path.getsize(audio_path)
    except OSError:
        size = 0

    if size and size <= _WHISPER_DIRECT_LIMIT:
        return _whisper_one(audio_path)

    logger.info(f"Audio {size} bytes > 直送上限。分割して起こします。")
    tmpdir = tempfile.mkdtemp(prefix="whisper_chunks_")
    parts = []
    try:
        for i in range(_MAX_CHUNKS):
            start = i * _CHUNK_SECONDS
            out = os.path.join(tmpdir, f"chunk_{i:03d}.m4a")
            # -ss/-t で10分ずつ切り出し、16kHz mono AAC 64k に再エンコード（チャンクを小さく）
            cmd = [
                FFMPEG, "-y", "-loglevel", "error",
                "-ss", str(start), "-t", str(_CHUNK_SECONDS),
                "-i", audio_path,
                "-ac", "1", "-ar", "16000", "-c:a", "aac", "-b:a", "64k",
                out,
            ]
            subprocess.run(cmd, check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            # 範囲外(=元の長さを超えた)チャンクは中身が無く極小になる → そこで打ち切り
            if (not os.path.exists(out)) or os.path.getsize(out) < 2048:
                if os.path.exists(out):
                    os.remove(out)
                break
            parts.append(out)

        if not parts:
            # 分割に失敗したら最後の手段で直送を試みる
            return _whisper_one(audio_path)

        logger.info(f"{len(parts)}チャンクに分割。順に文字起こし中。")
        texts = []
        for idx, p in enumerate(parts, 1):
            texts.append(str(_whisper_one(p)).strip())
            logger.info(f"  chunk {idx}/{len(parts)} 完了")
        return "\n".join(t for t in texts if t)
    finally:
        for p in parts:
            try:
                os.remove(p)
            except OSError:
                pass
        try:
            os.rmdir(tmpdir)
        except OSError:
            pass


def _format_minutes(transcript: str) -> str:
    """Claude で議事録に整形（LINEのスマホ表示向け）"""
    today = now_jst().strftime("%Y年%m月%d日 %H:%M")

    msg = claude_client.messages.create(
        model="claude-haiku-4-5-20251001",
        max_tokens=1500,
        messages=[{
            "role": "user",
            "content": f"""以下の音声書き起こしを議事録にまとめてください。
LINEのスマホ画面で読みやすいよう、簡潔にまとめてください。

書き起こし：
{transcript}

出力形式（このまま使う）：
{today}

■ 決定事項
・（重要な決定を箇条書き。なければ「なし」）

■ TODO・アクション
・（誰が・何を・いつまでに。なければ「なし」）

■ 備考
・（重要な補足のみ。なければ省略）

余計な前置きなく、上記形式だけで回答してください。"""
        }]
    )
    return msg.content[0].text


# ─────────────────────────────────────────
# レシート処理パイプライン
# ─────────────────────────────────────────

GAS_WEBHOOK_URL = os.environ.get("GAS_WEBHOOK_URL", "").strip()

RECEIPT_PROMPT = """このレシート/領収書の画像から情報を読み取り、JSONのみで回答してください。

読み取れない項目はnullにしてください。金額は数値（円、カンマなし）。

勘定科目は以下から最適なものを選択（個人事業主・建築設計/AIコンサル/アプリ開発/現場監督業）：
消耗品費 / 旅費交通費 / 接待交際費 / 会議費 / 通信費 / 車両費 / 燃料費 /
新聞図書費 / 外注費 / 地代家賃 / 水道光熱費 / 修繕費 / 広告宣伝費 / 支払手数料 / 雑費

出力形式（JSONのみ、説明文なし）：
{
  "is_receipt": true,
  "date": "2026-07-02",
  "store": "店名",
  "total": 1234,
  "tax": 112,
  "category": "消耗品費",
  "payment": "現金 / クレジット / 電子マネー / 不明",
  "items": "主な購入品の要約（20字以内）",
  "confidence": "high / medium / low"
}

レシートや領収書でない画像の場合は {"is_receipt": false} のみ返してください。"""


def process_receipt(message_id: str, user_id: str):
    """レシート画像 → Claude Vision → スプレッドシート記帳 → LINE返信"""
    try:
        logger.info(f"Processing receipt: {message_id}")

        # 1. 画像ダウンロード
        image_bytes, media_type = _download_image(message_id)
        image_b64 = base64.standard_b64encode(image_bytes).decode("ascii")

        # 2. Claude Vision で読み取り
        data = _extract_receipt(image_b64, media_type)

        if not data.get("is_receipt"):
            _push(user_id, "🤔 レシートとして認識できませんでした。\n明るい場所で全体が写るように撮り直してみてください。")
            return

        # 3. スプレッドシートに記帳（GAS Webhook）
        if not GAS_WEBHOOK_URL:
            _push(user_id, "⚠️ スプレッドシート未設定（GAS_WEBHOOK_URL）\n読み取り結果:\n" + json.dumps(data, ensure_ascii=False, indent=1))
            return

        payload = {
            "date": data.get("date"),
            "store": data.get("store"),
            "total": data.get("total"),
            "tax": data.get("tax"),
            "category": data.get("category"),
            "payment": data.get("payment"),
            "items": data.get("items"),
            "confidence": data.get("confidence"),
            "image_base64": image_b64,
            "media_type": media_type,
        }
        with httpx.Client(timeout=60, follow_redirects=True) as client:
            res = client.post(GAS_WEBHOOK_URL, json=payload)
            res.raise_for_status()
            gas_result = res.json()

        # 4. LINE に確認メッセージ
        total = data.get("total")
        total_str = f"¥{total:,}" if isinstance(total, (int, float)) else "不明"
        note = "" if data.get("confidence") == "high" else "\n⚠️ 読み取り精度が低めです。シートを確認してください。"
        row = gas_result.get("row", "?")
        _push(
            user_id,
            f"✅ 記帳しました（{row}行目）\n\n"
            f"📅 {data.get('date') or '日付不明'}\n"
            f"🏪 {data.get('store') or '店名不明'}\n"
            f"💰 {total_str}\n"
            f"📂 {data.get('category') or '未分類'}\n"
            f"💳 {data.get('payment') or '不明'}"
            f"{note}"
        )
        logger.info(f"Receipt logged: {data.get('store')} {total}")

    except Exception as e:
        logger.error(f"Receipt error: {e}", exc_info=True)
        _push(user_id, f"⚠️ レシート処理でエラーが発生しました\n{str(e)}")


def _download_image(message_id: str) -> tuple[bytes, str]:
    """LINE Content API から画像をダウンロード"""
    url = f"https://api-data.line.me/v2/bot/message/{message_id}/content"
    headers = {"Authorization": f"Bearer {LINE_TOKEN}"}
    with httpx.Client(timeout=30) as client:
        res = client.get(url, headers=headers)
        res.raise_for_status()
    media_type = res.headers.get("Content-Type", "image/jpeg").split(";")[0]
    return res.content, media_type


def _extract_receipt(image_b64: str, media_type: str) -> dict:
    """Claude Vision でレシート情報を抽出"""
    msg = claude_client.messages.create(
        model="claude-haiku-4-5-20251001",
        max_tokens=500,
        messages=[{
            "role": "user",
            "content": [
                {
                    "type": "image",
                    "source": {
                        "type": "base64",
                        "media_type": media_type,
                        "data": image_b64,
                    },
                },
                {"type": "text", "text": RECEIPT_PROMPT},
            ],
        }],
    )
    text = msg.content[0].text.strip()
    # コードブロックで囲まれた場合に対応
    if text.startswith("```"):
        text = text.split("```")[1]
        if text.startswith("json"):
            text = text[4:]
    return json.loads(text.strip())


# ─────────────────────────────────────────
# LINE 送信ヘルパー
# ─────────────────────────────────────────

def _reply(reply_token: str, text: str):
    with ApiClient(line_config) as api:
        MessagingApi(api).reply_message(
            ReplyMessageRequest(reply_token=reply_token, messages=[TextMessage(text=text)])
        )

def _broadcast(text: str):
    url = "https://api.line.me/v2/bot/message/broadcast"
    token = LINE_TOKEN.encode("ascii", errors="ignore").decode("ascii")
    headers = {"Authorization": f"Bearer {token}"}
    payload = {"messages": [{"type": "text", "text": text}]}
    with httpx.Client(timeout=30) as client:
        res = client.post(url, headers=headers, json=payload)
        res.raise_for_status()

def _push(user_id: str, text: str):
    url = "https://api.line.me/v2/bot/message/push"
    token = LINE_TOKEN.encode("ascii", errors="ignore").decode("ascii")
    headers = {"Authorization": f"Bearer {token}"}
    payload = {"to": user_id, "messages": [{"type": "text", "text": text}]}
    with httpx.Client(timeout=30) as client:
        res = client.post(url, headers=headers, json=payload)
        res.raise_for_status()


# ─────────────────────────────────────────
# 起動
# ─────────────────────────────────────────

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    logger.info(f"LINE秘書 起動中... port {port}")
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")

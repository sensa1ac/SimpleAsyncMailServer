import asyncio
import sqlite3
import email
import email.utils
import uuid
import re
import logging
import traceback
import tkinter as tk
from tkinter import messagebox
from email.message import EmailMessage
from typing import List, Dict
import time

# Настройка логирования
logging.basicConfig(
    level=logging.DEBUG, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Список активных IMAP-сессий
active_imap_sessions = []

# Инициализация базы данных SQLite
def init_db():
    conn = sqlite3.connect("mail.db", timeout=60)
    cursor = conn.cursor()
    cursor.execute(
        """CREATE TABLE IF NOT EXISTS users (
        username TEXT PRIMARY KEY,
        password TEXT
    )"""
    )
    cursor.execute(
        """CREATE TABLE IF NOT EXISTS folders (
        username TEXT,
        folder_name TEXT,
        uid_validity INTEGER,
        PRIMARY KEY (username, folder_name)
    )"""
    )
    cursor.execute(
        """CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        uid INTEGER,
        username TEXT,
        folder_name TEXT COLLATE NOCASE,
        sender TEXT,
        recipient TEXT,
        subject TEXT,
        body TEXT,
        date TEXT,
        message_id TEXT,
        flags TEXT DEFAULT ''
    )"""
    )
    cursor.execute(
        """CREATE TABLE IF NOT EXISTS attachments (
        id TEXT PRIMARY KEY,
        message_id TEXT,
        filename TEXT,
        mime_type TEXT,
        data BLOB,
        FOREIGN KEY (message_id) REFERENCES messages(id)
    )"""
    )
    # Очищаем таблицы для чистого старта
    cursor.execute("DELETE FROM messages")
    cursor.execute("DELETE FROM attachments")
    cursor.execute("REINDEX messages")
    # Добавляем тестового пользователя user1@10.0.0.1
    cursor.execute(
        "INSERT OR REPLACE INTO users (username, password) VALUES (?, ?)",
        ("user1@10.0.0.1", "password"),
    )
    for folder in ["Inbox", "Sent", "Trash"]:
        cursor.execute(
            "INSERT OR IGNORE INTO folders (username, folder_name, uid_validity) VALUES (?, ?, ?)",
            (
                "user1@10.0.0.1",
                folder,
                int(time.time()),
            ),
        )
    conn.commit()
    conn.close()
    logger.info("Database initialized, messages and attachments tables cleared and reindexed")

# SMTP Server
class SMTPServer(asyncio.Protocol):
    def connection_made(self, transport):
        self.transport = transport
        self.buffer = b""
        self.state = "HELO"
        self.body = []
        self.max_body_size = 50_000_000  # 50 МБ
        logger.info("SMTP connection established")
        self.transport.write(b"220 SMTP Server ready\r\n")

    def data_received(self, data):
        self.buffer += data
        logger.debug(f"SMTP received {len(data)} bytes, total buffer={len(self.buffer)}")

        if self.state != "BODY":
            if self.buffer.endswith(b"\r\n"):
                lines = self.buffer.decode("utf-8", errors="replace").split("\r\n")
                self.buffer = lines[-1].encode("utf-8") if lines[-1] else b""
                for line in lines[:-1]:
                    line = line.strip()
                    if not line:
                        continue
                    logger.debug(f"SMTP command: {line[:100]}")
                    if self.state == "HELO" and line.startswith(("HELO", "EHLO")):
                        self.transport.write(b"250 OK\r\n")
                        self.state = "MAIL"
                    elif self.state == "MAIL" and line.startswith("MAIL FROM:"):
                        self.mail_from = line[10:].strip()
                        self.transport.write(b"250 OK\r\n")
                        self.state = "RCPT"
                    elif self.state == "RCPT" and line.startswith("RCPT TO:"):
                        self.rcpt_to = line[8:].strip()
                        self.transport.write(b"250 OK\r\n")
                        self.state = "DATA"
                    elif self.state == "DATA" and line == "DATA":
                        self.transport.write(
                            b"354 Start mail input; end with <CRLF>.<CRLF>\r\n"
                        )
                        self.state = "BODY"
                        self.body = []
                    elif line == "QUIT":
                        self.transport.write(b"221 Bye\r\n")
                        self.transport.close()
                        logger.debug("SMTP QUIT")
                    else:
                        self.transport.write(b"500 Error\r\n")
        else:
            # Проверяем завершение тела письма
            if self.buffer.endswith(b"\r\n.\r\n"):
                try:
                    # Логируем содержимое self.body для диагностики
                    logger.debug(f"SMTP body lines: {len(self.body)} lines, first few: {self.body[:5]}")
                    body = "\r\n".join(self.body)
                    logger.debug(f"Received email body, length={len(body)}")
                    if len(body) > self.max_body_size:
                        logger.error(f"Email body too large: {len(body)} bytes")
                        self.transport.write(b"552 Message size exceeds limit\r\n")
                        self.state = "MAIL"
                        self.body = []
                        self.buffer = b""
                        return
                    # Отправляем немедленный ответ клиенту
                    self.transport.write(b"250 OK\r\n")
                    # Обрабатываем письмо асинхронно
                    asyncio.create_task(self.process_email(self.mail_from, self.rcpt_to, body))
                    self.state = "MAIL"
                    self.body = []
                    self.buffer = b""
                except Exception as e:
                    logger.error(f"Error processing body: {e}")
                    self.transport.write(b"500 Error processing body\r\n")
                    self.state = "MAIL"
                    self.body = []
                    self.buffer = b""
            else:
                # Накапливаем строки тела
                lines = self.buffer.decode("utf-8", errors="replace").split("\r\n")
                self.buffer = lines[-1].encode("utf-8") if lines[-1] else b""
                for line in lines[:-1]:
                    self.body.append(line)
                    if len("\r\n".join(self.body)) > self.max_body_size:
                        logger.error(f"Email body too large during accumulation: {len('\r\n'.join(self.body))} bytes")
                        self.transport.write(b"552 Message size exceeds limit\r\n")
                        self.state = "MAIL"
                        self.body = []
                        self.buffer = b""
                        return

    async def process_email(self, sender: str, recipient: str, body: str):
        start_time = time.time()
        try:
            logger.debug("Starting email processing")
            # Разбираем сообщение с таймаутом
            msg = await asyncio.wait_for(
                asyncio.get_event_loop().run_in_executor(None, email.message_from_string, body),
                timeout=10.0
            )
            logger.debug("Message parsed")
            # Логируем заголовки и тело
            headers = {k: msg[k] for k in msg.keys()}
            logger.debug(f"Message headers: {headers}")
            body_content = msg.get_payload(decode=False) if not msg.is_multipart() else "Multipart message"
            logger.debug(f"Message body preview: {str(body_content)[:100]}")
            if not msg.get("Content-Length"):
                body_content = body.split("\r\n\r\n", 1)[1] if "\r\n\r\n" in body else ""
                msg.add_header("Content-Length", str(len(body_content.encode("utf-8"))))
                body = msg.as_string()
            attachments = await self.extract_attachments(msg)
            await self.save_email(sender, recipient, body, attachments)
            await self.notify_sessions(sender, recipient)
        except asyncio.TimeoutError:
            logger.error("Timeout parsing email message")
            self.transport.write(b"451 Timeout parsing message\r\n")
        except Exception as e:
            logger.error(f"Error processing email: {e}")
            traceback.print_exc()
        finally:
            elapsed_time = time.time() - start_time
            logger.debug(f"process_email took {elapsed_time:.3f} seconds")

    async def extract_attachments(self, msg: EmailMessage) -> List[Dict]:
        start_time = time.time()
        attachments = []
        if msg.is_multipart():
            logger.debug("Processing multipart message")
            for part in msg.walk():
                if part.get_content_maintype() == "multipart":
                    continue
                if part.get("Content-Disposition") is None:
                    continue
                filename = part.get_filename()
                if filename:
                    data = part.get_payload(decode=True)
                    if not data:
                        logger.warning(f"No data for attachment {filename}")
                        continue
                    if len(data) > 5_000_000:  # Ограничение 5 МБ
                        logger.error(f"Attachment {filename} too large: {len(data)} bytes")
                        continue
                    mime_type = part.get_content_type()
                    attachments.append({
                        "filename": filename,
                        "mime_type": mime_type,
                        "data": data  # Сохраняем сырые байты
                    })
                    logger.debug(f"Extracted attachment: filename={filename}, mime_type={mime_type}, data_len={len(data)}")
        elapsed_time = time.time() - start_time
        logger.debug(f"extract_attachments took {elapsed_time:.3f} seconds")
        return attachments

    async def save_email(self, sender: str, recipient: str, body: str, attachments: List[Dict]):
        start_time = time.time()
        try:
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            msg = email.message_from_string(body)
            subject = msg.get("Subject", "No Subject")
            decoded_subject = str(email.header.make_header(email.header.decode_header(subject)))
            date = msg.get("Date", email.utils.formatdate())
            message_id = msg.get("Message-ID", f"<{uuid.uuid4()}@10.0.0.1>")

            clean_sender = re.search(r"<([^>]+)>", sender)
            clean_sender = clean_sender.group(1) if clean_sender else sender.strip()
            clean_recipient = re.search(r"<([^>]+)>", recipient)
            clean_recipient = (
                clean_recipient.group(1) if clean_recipient else recipient.strip()
            )

            logger.debug(
                f"Saving email: sender={clean_sender}, recipient={clean_recipient}, subject={decoded_subject}, message_id={message_id}, body_len={len(body)}"
            )

            cursor.execute(
                "SELECT id FROM messages WHERE message_id = ? AND username = ?",
                (message_id, clean_recipient),
            )
            if cursor.fetchone():
                logger.debug(
                    f"Email with Message-ID {message_id} already exists, skipping"
                )
                conn.close()
                return

            def get_next_uid(folder, username):
                cursor.execute(
                    "SELECT MAX(uid) FROM messages WHERE username = ? AND folder_name = ?",
                    (username, folder),
                )
                max_uid = cursor.fetchone()[0]
                return (max_uid or 0) + 1

            # Сохранение в Inbox
            inbox_id = str(uuid.uuid4())
            inbox_uid = get_next_uid("Inbox", clean_recipient)
            cursor.execute(
                """INSERT INTO messages (id, uid, username, folder_name, sender, recipient, subject, body, date, message_id, flags)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    inbox_id,
                    inbox_uid,
                    clean_recipient,
                    "Inbox",
                    sender,
                    recipient,
                    decoded_subject,
                    body,
                    date,
                    message_id,
                    "",
                ),
            )
            logger.debug(f"Saved to Inbox: id={inbox_id}, uid={inbox_uid}")

            # Сохранение вложений для Inbox
            for attachment in attachments:
                attachment_id = str(uuid.uuid4())
                cursor.execute(
                    """INSERT INTO attachments (id, message_id, filename, mime_type, data)
                       VALUES (?, ?, ?, ?, ?)""",
                    (
                        attachment_id,
                        inbox_id,
                        attachment["filename"],
                        attachment["mime_type"],
                        sqlite3.Binary(attachment["data"]),  # Сохраняем как BLOB
                    ),
                )
                logger.debug(f"Saved attachment: id={attachment_id}, filename={attachment['filename']}")

            # Сохранение в Sent
            sent_id = str(uuid.uuid4())
            sent_uid = get_next_uid("Sent", clean_sender)
            cursor.execute(
                """INSERT INTO messages (id, uid, username, folder_name, sender, recipient, subject, body, date, message_id, flags)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    sent_id,
                    sent_uid,
                    clean_sender,
                    "Sent",
                    sender,
                    recipient,
                    decoded_subject,
                    body,
                    date,
                    message_id,
                    "\\Seen",
                ),
            )
            logger.debug(f"Saved to Sent: id={sent_id}, uid={sent_uid}")

            # Сохранение вложений для Sent
            for attachment in attachments:
                attachment_id = str(uuid.uuid4())
                cursor.execute(
                    """INSERT INTO attachments (id, message_id, filename, mime_type, data)
                       VALUES (?, ?, ?, ?, ?)""",
                    (
                        attachment_id,
                        sent_id,
                        attachment["filename"],
                        attachment["mime_type"],
                        sqlite3.Binary(attachment["data"]),  # Сохраняем как BLOB
                    ),
                )
                logger.debug(f"Saved attachment: id={attachment_id}, filename={attachment['filename']}")

            conn.commit()
            conn.close()

        except Exception as e:
            logger.error(f"Error saving email: {e}")
            traceback.print_exc()
        finally:
            elapsed_time = time.time() - start_time
            logger.debug(f"save_email took {elapsed_time:.3f} seconds")

    async def notify_sessions(self, sender: str, recipient: str):
        start_time = time.time()
        try:
            clean_sender = re.search(r"<([^>]+)>", sender)
            clean_sender = clean_sender.group(1) if clean_sender else sender.strip()
            clean_recipient = re.search(r"<([^>]+)>", recipient)
            clean_recipient = (
                clean_recipient.group(1) if clean_recipient else recipient.strip()
            )
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            for folder in ["Inbox", "Sent"]:
                target_username = clean_recipient if folder == "Inbox" else clean_sender
                cursor.execute(
                    "SELECT COUNT(*) FROM messages WHERE username = ? AND folder_name = ?",
                    (target_username, folder),
                )
                count = cursor.fetchone()[0]
                cursor.execute(
                    "SELECT COUNT(*) FROM messages WHERE username = ? AND folder_name = ? AND flags NOT LIKE '%\\Seen%'",
                    (target_username, folder),
                )
                recent = cursor.fetchone()[0]
                for session in active_imap_sessions:
                    if session.username == target_username and session.state == "AUTH":
                        try:
                            session.transport.write(
                                f"* {count} EXISTS\r\n* {recent} RECENT\r\n".encode()
                            )
                            logger.debug(
                                f"IMAP: Sent EXISTS and RECENT to {target_username} for {folder}: {count} messages, {recent} recent"
                            )
                        except Exception as e:
                            logger.error(f"IMAP: Error sending EXISTS for {folder}: {e}")
            conn.close()
        except Exception as e:
            logger.error(f"Notify sessions error: {e}")
        finally:
            elapsed_time = time.time() - start_time
            logger.debug(f"notify_sessions took {elapsed_time:.3f} seconds")

# IMAP Server
class IMAPServer(asyncio.Protocol):
    def connection_made(self, transport):
        self.transport = transport
        self.buffer = b""
        self.state = "NOT_AUTH"
        self.username = None
        self.tag = None
        self.append_data = None
        self.selected_folder = None
        self.append_bytes_received = 0
        active_imap_sessions.append(self)
        logger.info("IMAP connection established")
        self.transport.write(b"* OK IMAP Server ready\r\n")

    def connection_lost(self, exc):
        if self in active_imap_sessions:
            active_imap_sessions.remove(self)
            logger.info("IMAP connection closed")
        super().connection_lost(exc)

    def data_received(self, data):
        self.buffer += data
        if self.append_data:
            self.append_bytes_received += len(data)
            self.append_data["body"] += data.decode("utf-8", errors="replace")
            logger.debug(
                f"IMAP APPEND: Received {len(data)} bytes, total={self.append_bytes_received}/{self.append_data['size']}"
            )
            if self.append_bytes_received >= self.append_data["size"]:
                asyncio.create_task(self.finish_append())
                self.buffer = b""
                self.append_data = None
                self.append_bytes_received = 0
            return
        else:
            if self.buffer.endswith(b"\r\n"):
                lines = self.buffer.decode("utf-8", errors="replace").split("\r\n")
                self.buffer = lines[-1].encode("utf-8") if lines[-1] else b""
                for line in lines[:-1]:
                    line = line.strip()
                    if not line:
                        continue
                    self.process_command(line)

    def process_command(self, line: str):
        parts = line.split(maxsplit=2)
        if not parts:
            self.transport.write(b"* BAD Empty command\r\n")
            return
        self.tag = parts[0]
        command = parts[1].upper() if len(parts) > 1 else ""
        args = parts[2] if len(parts) > 2 else ""

        if self.state == "NOT_AUTH":
            if command == "CAPABILITY":
                self.handle_capability()
            elif command == "LOGIN":
                self.handle_login(args)
            else:
                self.transport.write(
                    f"{self.tag} NO Command not allowed in NOT_AUTH state\r\n".encode()
                )
                logger.warning(f"Invalid command in NOT_AUTH: {command}")
        elif self.state == "AUTH":
            if command == "CAPABILITY":
                self.handle_capability()
            elif command == "LIST":
                self.handle_list(args)
            elif command == "LSUB":
                self.handle_lsub(args)
            elif command == "SELECT":
                self.handle_select(args)
            elif command == "FETCH":
                self.handle_fetch(args)
            elif command == "APPEND":
                self.handle_append(args)
            elif command == "CREATE":
                self.handle_create(args)
            elif command == "DELETE":
                self.handle_delete(args)
            elif command == "STORE":
                self.handle_store(args)
            elif command == "NOOP":
                self.handle_noop()
            elif command == "STATUS":
                self.handle_status(args)
            elif command == "LOGOUT":
                self.transport.write(
                    f"* BYE IMAP server signing off\r\n{self.tag} OK LOGOUT completed\r\n".encode()
                )
                self.transport.close()
                logger.info("IMAP logout")
            elif command == "UID":
                self.handle_uid(args)
            else:
                self.transport.write(f"{self.tag} NO Unknown command\r\n".encode())
                logger.warning(f"Unknown IMAP command: {command}")

    def handle_capability(self):
        response = [
            b"* CAPABILITY IMAP4rev1 LOGIN APPEND UIDPLUS STATUS\rペン",
            f"{self.tag} OK CAPABILITY completed\r\n".encode(),
        ]
        for line in response:
            self.transport.write(line)
        logger.debug("IMAP CAPABILITY executed")

    def handle_login(self, command: str):
        try:
            parts = command.split()
            if len(parts) < 2:
                self.transport.write(f"{self.tag} NO Invalid LOGIN syntax\r\n".encode())
                return
            username = parts[0].strip('"')
            password = parts[1].strip('"')
            if self.authenticate(username, password):
                self.state = "AUTH"
                self.username = username
                self.transport.write(f"{self.tag} OK LOGIN completed\r\n".encode())
                logger.info(f"IMAP login successful: {username}")
            else:
                self.transport.write(f"{self.tag} NO Invalid credentials\r\n".encode())
                logger.warning(f"IMAP login failed: {username}")
        except Exception as e:
            logger.error(f"LOGIN error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO LOGIN failed\r\n".encode())

    def authenticate(self, username: str, password: str) -> bool:
        try:
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute("SELECT password FROM users WHERE username = ?", (username,))
            result = cursor.fetchone()
            conn.close()
            return result and result[0] == password
        except Exception as e:
            logger.error(f"Authentication error: {e}")
            return False

    def handle_list(self, command: str):
        try:
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT folder_name FROM folders WHERE username = ?", (self.username,)
            )
            folders = cursor.fetchall()
            conn.close()
            response = [
                b'* LIST () "/" "' + folder[0].encode() + b'"\r\n' for folder in folders
            ]
            response.append(f"{self.tag} OK LIST completed\r\n".encode())
            for line in response:
                self.transport.write(line)
            logger.debug("IMAP LIST executed")
        except Exception as e:
            logger.error(f"LIST error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO LIST failed\r\n".encode())

    def handle_lsub(self, command: str):
        try:
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT folder_name FROM folders WHERE username = ?", (self.username,)
            )
            folders = cursor.fetchall()
            conn.close()
            response = [
                b'* LSUB () "/" "' + folder[0].encode() + b'"\r\n' for folder in folders
            ]
            response.append(f"{self.tag} OK LSUB completed\r\n".encode())
            for line in response:
                self.transport.write(line)
            logger.debug("IMAP LSUB executed")
        except Exception as e:
            logger.error(f"LSUB error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO LSUB failed\r\n".encode())

    def handle_select(self, command: str):
        try:
            folder = command.strip('"') or "Inbox"
            self.selected_folder = folder
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT id, uid, folder_name, subject, body FROM messages WHERE username = ?",
                (self.username,),
            )
            all_user_messages = cursor.fetchall()
            logger.debug(
                f"IMAP SELECT {folder}: All messages for {self.username}: {[(m[0], m[1], m[2], m[3], len(m[4]) if m[4] else 0) for m in all_user_messages]}"
            )
            cursor.execute(
                "SELECT id, uid, folder_name, subject, body FROM messages WHERE username = ? AND folder_name = ? ORDER BY uid",
                (self.username, folder),
            )
            all_messages = cursor.fetchall()
            logger.debug(
                f"IMAP SELECT {folder}: SQL query returned: {[(m[0], m[1], m[2], m[3], len(m[4]) if m[4] else 0) for m in all_messages]}"
            )
            cursor.execute(
                "SELECT COUNT(*) FROM messages WHERE username = ? AND folder_name = ?",
                (self.username, folder),
            )
            count = cursor.fetchone()[0]
            cursor.execute(
                "SELECT COUNT(*) FROM messages WHERE username = ? AND folder_name = ? AND flags NOT LIKE '%\\Seen%'",
                (self.username, folder),
            )
            recent = cursor.fetchone()[0]
            cursor.execute(
                "SELECT uid FROM messages WHERE username = ? AND folder_name = ? ORDER BY uid",
                (self.username, folder),
            )
            messages = cursor.fetchall()
            cursor.execute(
                "SELECT uid_validity FROM folders WHERE username = ? AND folder_name = ?",
                (self.username, folder),
            )
            result = cursor.fetchone()
            if result is None:
                uid_validity = int(time.time())
                cursor.execute(
                    "INSERT INTO folders (username, folder_name, uid_validity) VALUES (?, ?, ?)",
                    (self.username, folder, uid_validity),
                )
                conn.commit()
            else:
                uid_validity = result[0]
            conn.close()
            response = [
                f"* {count} EXISTS\r\n".encode(),
                f"* {recent} RECENT\r\n".encode(),
                f"* OK [UIDVALIDITY {uid_validity}] UIDs valid\r\n".encode(),
                f"* OK [UIDNEXT {max([m[0] for m in messages] or [0]) + 1}] Predicted next UID\r\n".encode(),
                f"* FLAGS (\\Answered \\Flagged \\Deleted \\Seen)\r\n".encode(),
                f"* OK [PERMANENTFLAGS (\\Answered \\Flagged \\Deleted \\Seen)] Permanent flags\r\n".encode(),
                f"{self.tag} OK [READ-WRITE] SELECT completed\r\n".encode(),
            ]
            for line in response:
                self.transport.write(line)
            logger.debug(
                f"IMAP SELECT {folder}: {count} messages, {recent} recent, messages: {[(m[0], m[1], m[2], m[3], len(m[4]) if m[4] else 0) for m in all_messages]}"
            )
        except Exception as e:
            logger.error(f"SELECT error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO SELECT failed\r\n".encode())

    def handle_fetch(self, command: str):
        try:
            parts = command.split(maxsplit=1)
            sequence = parts[0]
            fetch_items = parts[1].strip("()") if len(parts) > 1 else "ALL"
            folder = self.selected_folder or "Inbox"
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT m.id, m.uid, m.sender, m.recipient, m.subject, m.body, m.date, m.flags, m.message_id "
                "FROM messages m WHERE m.username = ? AND m.folder_name = ? ORDER BY m.uid",
                (self.username, folder),
            )
            messages = cursor.fetchall()
            conn.close()

            sequence_parts = sequence.split(":")
            start_seq = int(sequence_parts[0]) if sequence_parts[0].isdigit() else 1
            end_seq = (
                len(messages)
                if len(sequence_parts) > 1 and sequence_parts[1] == "*"
                else start_seq
            )

            for i, msg in enumerate(messages, 1):
                if start_seq <= i <= end_seq:
                    (
                        msg_id,
                        uid,
                        sender,
                        recipient,
                        subject,
                        body,
                        date,
                        flags,
                        message_id,
                    ) = msg
                    msg_data = body.encode("utf-8", errors="replace")
                    logger.debug(
                        f"IMAP FETCH: Sending body for uid={uid}, body_len={len(msg_data)}"
                    )
                    response = []
                    fetch_items_list = fetch_items.upper().split()
                    if "FLAGS" in fetch_items_list:
                        response.append(
                            f"* {i} FETCH (FLAGS ({flags or ''}) UID {uid})\r\n".encode()
                        )
                    if "RFC822.SIZE" in fetch_items_list:
                        response.append(
                            f"* {i} FETCH (UID {uid} RFC822.SIZE {len(msg_data)})\r\n".encode()
                        )
                    if any(
                        item in ["RFC822", "BODY[]", "ALL"] for item in fetch_items_list
                    ):
                        response.append(
                            f"* {i} FETCH (UID {uid} BODY[] {{{len(msg_data)}}}\r\n".encode()
                        )
                        response.append(msg_data)
                        response.append(b")\r\n")
                        logger.debug(
                            f"IMAP FETCH: Sent BODY[] for uid={uid}, msg_data_len={len(msg_data)}"
                        )
                    for line in response:
                        self.transport.write(line)
            self.transport.write(f"{self.tag} OK FETCH completed\r\n".encode())
            logger.debug(
                f"IMAP FETCH {sequence} {fetch_items} in {folder}: {len(messages)} messages"
            )
        except Exception as e:
            logger.error(f"FETCH error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO FETCH failed\r\n".encode())

    def handle_uid(self, command: str):
        try:
            parts = command.split(maxsplit=1)
            subcommand = parts[0].upper()
            args = parts[1] if len(parts) > 1 else ""
            if subcommand == "FETCH":
                self.handle_uid_fetch(args)
            elif subcommand == "STORE":
                self.handle_store(args)
            else:
                self.transport.write(
                    f"{self.tag} NO Unsupported UID command\r\n".encode()
                )
                logger.warning(f"Unsupported UID command: {subcommand}")
        except Exception as e:
            logger.error(f"UID error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO UID failed\r\n".encode())

    def handle_uid_fetch(self, args: str):
        try:
            start_time = time.time()
            parts = args.split(maxsplit=1)
            sequence = parts[0]
            fetch_items = parts[1].strip("()") if len(parts) > 1 else "FLAGS"
            folder = self.selected_folder or "Inbox"
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT m.id, m.uid, m.sender, m.recipient, m.subject, m.body, m.date, m.flags, m.message_id "
                "FROM messages m WHERE m.username = ? AND m.folder_name = ? ORDER BY m.uid",
                (self.username, folder),
            )
            messages = cursor.fetchall()
            cursor.execute(
                "SELECT a.id, a.message_id, a.filename, a.mime_type, a.data "
                "FROM attachments a JOIN messages m ON a.message_id = m.id "
                "WHERE m.username = ? AND m.folder_name = ?",
                (self.username, folder),
            )
            attachments = cursor.fetchall()
            conn.close()

            sequence_parts = sequence.split(":")
            start_uid = int(sequence_parts[0]) if sequence_parts[0].isdigit() else 1
            end_uid = (
                max([m[1] for m in messages] or [0])
                if len(sequence_parts) > 1 and sequence_parts[1] == "*"
                else start_uid
            )

            response = []
            for i, msg in enumerate(messages, 1):
                (
                    msg_id,
                    uid,
                    sender,
                    recipient,
                    subject,
                    body,
                    date,
                    flags,
                    message_id,
                ) = msg
                if start_uid <= uid <= end_uid:
                    msg_data = body.encode("utf-8", errors="replace")
                    logger.debug(
                        f"IMAP UID FETCH: Sending body for uid={uid}, body_len={len(msg_data)}"
                    )
                    fetch_items_list = fetch_items.upper().split()
                    if "FLAGS" in fetch_items_list:
                        response.append(
                            f"* {i} FETCH (FLAGS ({flags or ''}) UID {uid})\r\n".encode()
                        )
                    if "RFC822.SIZE" in fetch_items_list:
                        response.append(
                            f"* {i} FETCH (UID {uid} RFC822.SIZE {len(msg_data)})\r\n".encode()
                        )
                    if any(
                        item.startswith("BODY.PEEK[HEADER.FIELDS")
                        for item in fetch_items_list
                    ):
                        fields_match = re.search(
                            r"BODY\.PEEK\[HEADER.FIELDS\s+\(([^\)]+)\)\]",
                            fetch_items,
                            re.IGNORECASE,
                        )
                        if fields_match:
                            fields = fields_match.group(1).split()
                            msg = email.message_from_string(body)
                            headers = []
                            for field in fields:
                                value = msg.get(field)
                                if value:
                                    decoded_value = str(
                                        email.header.make_header(email.header.decode_header(value))
                                    )
                                    headers.append(f"{field}: {decoded_value}")
                            headers_str = (
                                "\r\n".join(headers) + "\r\n" if headers else "\r\n"
                            )
                            headers_data = headers_str.encode("utf-8")
                            logger.debug(
                                f"IMAP UID FETCH: Sending headers for uid={uid}, headers={headers_str!r}"
                            )
                            response.append(
                                f"* {i} FETCH (BODY[HEADER.FIELDS ({' '.join(fields)})] {{{len(headers_data)}}}\r\n".encode()
                            )
                            response.append(headers_data)
                            response.append(b")\r\n")
                    if any(item in ["BODY[]", "RFC822"] for item in fetch_items_list):
                        response.append(
                            f"* {i} FETCH (UID {uid} BODY[] {{{len(msg_data)}}}\r\n".encode()
                        )
                        response.append(msg_data)
                        response.append(b")\r\n")
                        logger.debug(
                            f"IMAP UID FETCH: Sent BODY[] for uid={uid}, msg_data_len={len(msg_data)}"
                        )
                    if any(item.startswith("BODY.PEEK[") for item in fetch_items_list):
                        body_match = re.search(
                            r"BODY\.PEEK\[(\d+)\](?:<(\d+)\.(\d+)>)?",
                            fetch_items,
                            re.IGNORECASE,
                        )
                        if body_match:
                            section = int(body_match.group(1))
                            msg = email.message_from_string(body)
                            if msg.is_multipart() and section <= len(msg.get_payload()):
                                part = msg.get_payload(section - 1)
                                part_data = part.as_bytes()
                                response.append(
                                    f"* {i} FETCH (BODY[{section}] {{{len(part_data)}}}\r\n".encode()
                                )
                                response.append(part_data)
                                response.append(b")\r\n")
                                logger.debug(
                                    f"IMAP UID FETCH: Sent BODY[{section}] for uid={uid}, part_data_len={len(part_data)}"
                                )
                    if "BODYSTRUCTURE" in fetch_items_list:
                        msg = email.message_from_string(body)
                        bodystructure = self.get_bodystructure(msg)
                        response.append(
                            f"* {i} FETCH (BODYSTRUCTURE {bodystructure})\r\n".encode()
                        )
                        logger.debug(
                            f"IMAP UID FETCH: Sent BODYSTRUCTURE for uid={uid}, structure={bodystructure}"
                        )
            for line in response:
                self.transport.write(line)
            self.transport.write(f"{self.tag} OK UID FETCH completed\r\n".encode())
            logger.debug(
                f"IMAP UID FETCH {sequence} {fetch_items} in {folder}: {len(messages)} messages"
            )
        except Exception as e:
            logger.error(f"UID FETCH error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO UID FETCH failed\r\n".encode())
        finally:
            elapsed_time = time.time() - start_time
            logger.debug(f"handle_uid_fetch took {elapsed_time:.3f} seconds")

    def get_bodystructure(self, msg: EmailMessage) -> str:
        if not msg.is_multipart():
            content_type = msg.get_content_type()
            charset = msg.get_param("charset", "nil")
            disposition = (
                f'("attachment" ("filename" "{msg.get_filename()}"))'
                if msg.get_filename()
                else "nil"
            )
            payload = msg.get_payload(decode=True) or b""
            return f'("{content_type.split("/")[0]}" "{content_type.split("/")[1]}" nil nil nil "{msg.get_content_transfer_encoding() or "7bit"}" {len(payload)} {charset} {disposition}'
        parts = []
        for part in msg.get_payload():
            parts.append(self.get_bodystructure(part))
        return f'({" ".join(parts)}) "multipart" "{msg.get_content_subtype()}"'

    def handle_append(self, command: str):
        try:
            parts = re.match(
                r'"([^"]+)"\s*(?:\(([^)]+)\))?\s*\{(\d+)\}', command, re.IGNORECASE
            )
            if not parts:
                self.transport.write(
                    f"{self.tag} NO Invalid APPEND syntax\r\n".encode()
                )
                logger.error(f"APPEND syntax error: {command}")
                return
            folder = parts.group(1)
            flags = parts.group(2) or ""
            size = int(parts.group(3))

            self.append_data = {
                "folder": folder,
                "flags": flags,
                "size": size,
                "body": "",
                "sender": self.username,
                "recipient": self.username,
                "subject": "No Subject",
                "date": email.utils.formatdate(),
            }
            self.append_bytes_received = 0
            self.transport.write(b"+ Ready for literal data\r\n")
            logger.debug(
                f"IMAP APPEND started: folder={folder}, size={size}, flags={flags}"
            )
            asyncio.get_event_loop().call_later(10, self.timeout_append)
        except Exception as e:
            logger.error(f"APPEND error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO APPEND failed\r\n".encode())

    def timeout_append(self):
        if self.append_data:
            logger.error(
                f"APPEND timed out, received {self.append_bytes_received}/{self.append_data['size']} bytes"
            )
            self.transport.write(f"{self.tag} NO APPEND timed out\r\n".encode())
            self.append_data = None
            self.append_bytes_received = 0

    async def extract_attachments(self, msg: EmailMessage) -> List[Dict]:
        start_time = time.time()
        attachments = []
        if msg.is_multipart():
            logger.debug("Processing multipart message")
            for part in msg.walk():
                if part.get_content_maintype() == "multipart":
                    continue
                if part.get("Content-Disposition") is None:
                    continue
                filename = part.get_filename()
                if filename:
                    data = part.get_payload(decode=True)
                    if not data:
                        logger.warning(f"No data for attachment {filename}")
                        continue
                    if len(data) > 5_000_000:  # Ограничение 5 МБ
                        logger.error(f"Attachment {filename} too large: {len(data)} bytes")
                        continue
                    mime_type = part.get_content_type()
                    attachments.append({
                        "filename": filename,
                        "mime_type": mime_type,
                        "data": data  # Сохраняем сырые байты
                    })
                    logger.debug(f"Extracted attachment: filename={filename}, mime_type={mime_type}, data_len={len(data)}")
        elapsed_time = time.time() - start_time
        logger.debug(f"extract_attachments took {elapsed_time:.3f} seconds")
        return attachments

    async def finish_append(self):
        start_time = time.time()
        try:
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            body = self.append_data["body"]
            msg = email.message_from_string(body)
            # Логируем заголовки и тело
            headers = {k: msg[k] for k in msg.keys()}
            logger.debug(f"APPEND message headers: {headers}")
            body_content = msg.get_payload(decode=False) if not msg.is_multipart() else "Multipart message"
            logger.debug(f"APPEND message body preview: {str(body_content)[:100]}")
            subject = msg.get("Subject", self.append_data["subject"])
            decoded_subject = str(
                email.header.make_header(email.header.decode_header(subject))
            )
            date = msg.get("Date", self.append_data["date"])
            sender = msg.get("From", self.append_data["sender"])
            recipient = msg.get("To", self.append_data["recipient"])
            message_id = msg.get("Message-ID", f"<{uuid.uuid4()}@10.0.0.1>")
            attachments = await self.extract_attachments(msg)

            cursor.execute(
                "SELECT id FROM messages WHERE message_id = ? AND username = ? AND folder_name = ?",
                (message_id, self.username, self.append_data["folder"]),
            )
            if cursor.fetchone():
                logger.debug(
                    f"IMAP APPEND: Message with Message-ID {message_id} already exists in {self.append_data['folder']}, skipping"
                )
                self.transport.write(
                    f"{self.tag} OK [APPENDUID 1 0] APPEND completed (duplicate)\r\n".encode()
                )
                conn.close()
                return

            message_id_db = str(uuid.uuid4())
            cursor.execute(
                "SELECT MAX(uid) FROM messages WHERE username = ? AND folder_name = ?",
                (self.username, self.append_data["folder"]),
            )
            max_uid = cursor.fetchone()[0]
            next_uid = (max_uid or 0) + 1

            cursor.execute(
                """INSERT INTO messages (id, uid, username, folder_name, sender, recipient, subject, body, date, message_id, flags)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    message_id_db,
                    next_uid,
                    self.username,
                    self.append_data["folder"],
                    sender,
                    recipient,
                    decoded_subject,
                    body,
                    date,
                    message_id,
                    self.append_data["flags"],
                ),
            )

            for attachment in attachments:
                attachment_id = str(uuid.uuid4())
                cursor.execute(
                    """INSERT INTO attachments (id, message_id, filename, mime_type, data)
                       VALUES (?, ?, ?, ?, ?)""",
                    (
                        attachment_id,
                        message_id_db,
                        attachment["filename"],
                        attachment["mime_type"],
                        sqlite3.Binary(attachment["data"]),  # Сохраняем как BLOB
                    ),
                )
                logger.debug(
                    f"Saved attachment: id={attachment_id}, filename={attachment['filename']}"
                )

            conn.commit()

            for session in active_imap_sessions:
                if (
                    session.username == self.username
                    and session.selected_folder == self.append_data["folder"]
                ):
                    cursor.execute(
                        "SELECT COUNT(*) FROM messages WHERE username = ? AND folder_name = ?",
                        (self.username, self.append_data["folder"]),
                    )
                    count = cursor.fetchone()[0]
                    cursor.execute(
                        "SELECT COUNT(*) FROM messages WHERE username = ? AND folder_name = ? AND flags NOT LIKE '%\\Seen%'",
                        (self.username, self.append_data["folder"]),
                    )
                    recent = cursor.fetchone()[0]
                    try:
                        session.transport.write(
                            f"* {count} EXISTS\r\n* {recent} RECENT\r\n".encode()
                        )
                        logger.debug(
                            f"IMAP: Sent EXISTS to {self.username} for {self.append_data['folder']}: {count} messages, {recent} recent"
                        )
                    except Exception as e:
                        logger.error(f"IMAP: Error sending EXISTS: {e}")

            conn.close()
            self.transport.write(
                f"{self.tag} OK [APPENDUID 1 {next_uid}] APPEND completed\r\n".encode()
            )
            logger.debug(
                f"IMAP APPEND completed: id={message_id_db}, uid={next_uid}, folder={self.append_data['folder']}, subject={decoded_subject}"
            )
        except Exception as e:
            logger.error(f"APPEND finish error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO APPEND failed\r\n".encode())
        finally:
            self.append_data = None
            self.append_bytes_received = 0
            elapsed_time = time.time() - start_time
            logger.debug(f"finish_append took {elapsed_time:.3f} seconds")

    def handle_create(self, command: str):
        try:
            folder = command.strip('"')
            if not folder or folder in ["Inbox", "Sent", "Trash"]:
                self.transport.write(
                    f"{self.tag} NO Cannot create system folder\r\n".encode()
                )
                return
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute(
                "INSERT OR IGNORE INTO folders (username, folder_name, uid_validity) VALUES (?, ?, ?)",
                (
                    self.username,
                    folder,
                    int(time.time()),
                ),
            )
            conn.commit()
            conn.close()
            self.transport.write(f"{self.tag} OK CREATE completed\r\n".encode())
            logger.debug(f"IMAP CREATE {folder}")
        except Exception as e:
            logger.error(f"CREATE error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO CREATE failed\r\n".encode())

    def handle_delete(self, command: str):
        try:
            folder = command.strip('"')
            if not folder or folder in ["Inbox", "Sent", "Trash"]:
                self.transport.write(
                    f"{self.tag} NO Cannot delete system folder\r\n".encode()
                )
                return
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute(
                "DELETE FROM folders WHERE username = ? AND folder_name = ?",
                (self.username, folder),
            )
            cursor.execute(
                "DELETE FROM messages WHERE username = ? AND folder_name = ?",
                (self.username, folder),
            )
            cursor.execute(
                "DELETE FROM attachments WHERE message_id IN (SELECT id FROM messages WHERE username = ? AND folder_name = ?)",
                (self.username, folder),
            )
            conn.commit()
            conn.close()
            self.transport.write(f"{self.tag} OK DELETE completed\r\n".encode())
            logger.debug(f"IMAP DELETE {folder}")
        except Exception as e:
            logger.error(f"DELETE error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO DELETE failed\r\n".encode())

    def handle_store(self, command: str):
        try:
            parts = command.split(maxsplit=2)
            sequence = parts[0]
            operation = parts[1]
            flag = parts[2].strip("()")
            folder = self.selected_folder or "Inbox"
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT id, uid FROM messages WHERE username = ? AND folder_name = ? ORDER BY uid",
                (self.username, folder),
            )
            messages = cursor.fetchall()
            if sequence.isdigit() and int(sequence) <= len(messages):
                msg_id = messages[int(sequence) - 1][0]
                if flag == "\\Deleted" and operation == "+FLAGS":
                    cursor.execute(
                        "UPDATE messages SET folder_name = ? WHERE id = ? AND username = ?",
                        ("Trash", msg_id, self.username),
                    )
                else:
                    cursor.execute(
                        "UPDATE messages SET flags = ? WHERE id = ? AND username = ?",
                        (flag, msg_id, self.username),
                    )
                conn.commit()
                self.transport.write(
                    f"* {sequence} FETCH (FLAGS ({flag}))\r\n".encode()
                )
                self.transport.write(f"{self.tag} OK STORE completed\r\n".encode())
                logger.debug(f"IMAP STORE {sequence} {flag}")
            else:
                self.transport.write(f"{self.tag} NO No such message\r\n".encode())
            conn.close()
        except Exception as e:
            logger.error(f"STORE error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO STORE failed\r\n".encode())

    def handle_status(self, command: str):
        try:
            parts = re.match(r'"([^"]+)"\s+\(([^)]+)\)', command, re.IGNORECASE)
            if not parts:
                self.transport.write(
                    f"{self.tag} NO Invalid STATUS syntax\r\n".encode()
                )
                return
            folder = parts.group(1)
            items = parts.group(2).split()
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            response = [f'* STATUS "{folder}" (']
            status_items = []
            if "MESSAGES" in items:
                cursor.execute(
                    "SELECT COUNT(*) FROM messages WHERE username = ? AND folder_name = ?",
                    (self.username, folder),
                )
                count = cursor.fetchone()[0]
                status_items.append(f"MESSAGES {count}")
            if "RECENT" in items:
                cursor.execute(
                    "SELECT COUNT(*) FROM messages WHERE username = ? AND folder_name = ? AND flags NOT LIKE '%\\Seen%'",
                    (self.username, folder),
                )
                recent = cursor.fetchone()[0]
                status_items.append(f"RECENT {recent}")
            if "UIDNEXT" in items:
                cursor.execute(
                    "SELECT MAX(uid) FROM messages WHERE username = ? AND folder_name = ?",
                    (self.username, folder),
                )
                max_uid = cursor.fetchone()[0]
                uidnext = (max_uid or 0) + 1
                status_items.append(f"UIDNEXT {uidnext}")
            if "UNSEEN" in items:
                cursor.execute(
                    "SELECT COUNT(*) FROM messages WHERE username = ? AND folder_name = ? AND flags NOT LIKE '%\\Seen%'",
                    (self.username, folder),
                )
                unseen = cursor.fetchone()[0]
                status_items.append(f"UNSEEN {unseen}")
            response[0] += " ".join(status_items) + ")\r\n"
            response.append(f"{self.tag} OK STATUS completed\r\n")
            for line in response:
                self.transport.write(line.encode())
            logger.debug(f"IMAP STATUS {folder} {items}: {status_items}")
            conn.close()
        except Exception as e:
            logger.error(f"STATUS error: {e}")
            traceback.print_exc()
            self.transport.write(f"{self.tag} NO STATUS failed\r\n".encode())

    def handle_noop(self):
        self.transport.write(f"{self.tag} OK NOOP completed\r\n".encode())
        logger.debug("IMAP NOOP executed")

# GUI для регистрации
class RegistrationApp:
    def __init__(self, root):
        self.root = root
        self.root.title("Register Email Account")
        self.root.geometry("300x200")

        # Поля ввода
        tk.Label(root, text="Email:").pack(pady=5)
        self.email_entry = tk.Entry(root)
        self.email_entry.pack()

        tk.Label(root, text="Password:").pack(pady=5)
        self.password_entry = tk.Entry(root, show="*")
        self.password_entry.pack()

        # Кнопка
        tk.Button(root, text="Register", command=self.register).pack(pady=10)

    def validate_email(self, email: str) -> bool:
        return bool(re.match(r'^[a-zA-Z0-9@.]+$', email))

    def validate_password(self, password: str) -> bool:
        return bool(re.match(r'^[a-zA-Z0-9]+$', password))

    def register(self):
        email = self.email_entry.get().strip()
        password = self.password_entry.get().strip()

        if not email or not password:
            messagebox.showerror("Error", "Email and password cannot be empty")
            return

        if not self.validate_email(email):
            messagebox.showerror("Error", "Email can only contain English letters, digits, @, and .")
            return

        if not self.validate_password(password):
            messagebox.showerror("Error", "Password can only contain English letters and digits")
            return

        try:
            conn = sqlite3.connect("mail.db", timeout=60)
            cursor = conn.cursor()
            cursor.execute(
                "INSERT OR REPLACE INTO users (username, password) VALUES (?, ?)",
                (email, password),
            )
            for folder in ["Inbox", "Sent", "Trash"]:
                cursor.execute(
                    "INSERT OR IGNORE INTO folders (username, folder_name, uid_validity) VALUES (?, ?, ?)",
                    (
                        email,
                        folder,
                        int(time.time()),
                    ),
                )
            conn.commit()
            conn.close()
            messagebox.showinfo("Success", f"User {email} registered successfully")
            self.email_entry.delete(0, tk.END)
            self.password_entry.delete(0, tk.END)
        except sqlite3.OperationalError as e:
            messagebox.showerror("Error", f"Database error: {e}")
            logger.error(f"Registration error: {e}")
        except Exception as e:
            messagebox.showerror("Error", f"Failed to register: {e}")
            logger.error(f"Registration error: {e}")

def run_gui_and_servers():
    # Инициализация базы данных
    init_db()

    # Запуск GUI
    root = tk.Tk()
    app = RegistrationApp(root)

    # Запуск серверов в фоновом режиме
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    async def start_servers():
        loop = asyncio.get_running_loop()

        def smtp_factory():
            return SMTPServer()

        def imap_factory():
            return IMAPServer()

        smtp_server = await loop.create_server(smtp_factory, "10.0.0.1", 25)
        imap_server = await loop.create_server(imap_factory, "10.0.0.1", 143)
        logger.info("SMTP and IMAP servers started")

        async with smtp_server, imap_server:
            await asyncio.gather(smtp_server.serve_forever(), imap_server.serve_forever())

    # Запуск серверов в отдельной корутине
    loop.create_task(start_servers())

    # Запуск цикла событий asyncio в отдельном потоке
    def run_loop():
        loop.run_forever()

    import threading
    server_thread = threading.Thread(target=run_loop, daemon=True)
    server_thread.start()

    # Запуск GUI
    root.mainloop()

    # Остановка цикла asyncio при закрытии GUI
    loop.call_soon_threadsafe(loop.stop)
    loop.run_until_complete(loop.shutdown_asyncgens())
    loop.close()

def main():
    try:
        run_gui_and_servers()
    except KeyboardInterrupt:
        logger.info("Server stopped")
    except Exception as e:
        logger.error(f"Server error: {e}")
        traceback.print_exc()

if __name__ == "__main__":
    main()
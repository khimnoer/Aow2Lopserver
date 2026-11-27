#!/usr/bin/env python3
"""Relay server (skeleton) untuk multiplayer jarak jauh AoW2 Liberation of Peru.

Stdlib Python saja, tanpa dependensi luar. Tugas server ini HANYA:
  1. memasangkan dua client ke satu room (host CREATE, tamu JOIN <kode>),
  2. meneruskan byte mentah dua arah setelah keduanya PAIRED,
  3. menutup sisi lawan bila salah satu pihak disconnect.

Server TIDAK mengerti isi paket game (opaque byte pump). Framing paket game
(prefix panjang u16 big-endian per chunk) adalah urusan transport client
J2ME, bukan relay — lihat RELAY_DESIGN.md.

Protokol client <-> server (fase setup, baris ASCII diakhiri \\n):
  Client -> Server:
    HELLO AOW2P/1          identifikasi + cek versi protokol
    CREATE [kode]          minta room baru (host); tanpa kode = acak,
                           dengan kode 4 digit = minta kode itu
                           (bila sudah dipakai -> ERR TAKEN)
    JOIN <kode>            gabung ke room (tamu)
    LIST                   minta daftar room yang sedang menunggu (v2)
    QUIT                   batal / tutup sopan (fase setup saja)
  Server -> Client:
    OK HELLO               versi diterima
    ROOM <kode>            room dibuat, host menunggu (kode 4 digit)
    ROOMS <kode1> ...      daftar room menunggu, dipisah spasi (v2);
                           hanya "ROOMS" bila tidak ada room
    PAIRED                 room penuh (2 pemain), mulai forward mentah
    ERR <alasan>           NO_ROOM | FULL | BAD_CMD | VERSION | SERVER_FULL
                           | TAKEN (kode CREATE yang diminta sudah dipakai)
  Setelah PAIRED: tidak ada lagi perintah — semua byte diteruskan mentah
  sampai salah satu sisi menutup koneksi. JOIN yang gagal (kode salah)
  TIDAK menutup koneksi: server membalas ERR NO_ROOM dan client boleh
  mencoba kode lain dalam koneksi yang sama. LIST juga TIDAK menutup
  koneksi: client boleh LIST lagi, JOIN, atau QUIT dalam koneksi yang sama.

Cara jalan (tes lokal):
    python3 relay_server.py --port 19191
  lalu dari dua terminal / dua HP (satu jaringan):
    - client A: konek, kirim "HELLO AOW2P/1", "CREATE"  -> dapat ROOM <kode>
    - client B: konek, kirim "HELLO AOW2P/1", "JOIN <kode>" -> keduanya PAIRED

Server ini TIDAK bisa dijangkau dari HP user bila dijalankan di VM ini
(VM tidak punya rute inbound). Untuk main jarak jauh, jalankan di host
yang bisa dijangkau kedua HP — lihat RELAY_DESIGN.md bagian hosting.
"""

import argparse
import logging
import random
import select
import socket
import sys
import threading
import time

PROTOCOL = "AOW2P/1"
MAX_LINE = 256          # batas panjang satu baris setup (anti banjir)
CODE_MIN = 1000         # kode room 4 digit (mudah diketik di keypad J2ME)
CODE_MAX = 9999
CHUNK = 4096            # ukuran baca per pump
DEFAULT_PORT = 19191
DEFAULT_TTL = 300       # detik: room menunggu tamu sebelum hangus
DEFAULT_MAX_ROOMS = 100

log = logging.getLogger("aow2p-relay")


class Room:
    """Satu room: satu host menunggu, lalu satu tamu. Setelah PAIRED,
    room keluar dari registry dan socket dimiliki oleh pump threads."""

    def __init__(self, code, host_sock, host_addr):
        self.code = code
        self.host_sock = host_sock
        self.host_addr = host_addr
        self.created_at = time.time()
        self.paired = threading.Event()
        self.gone = False  # host pergi / room hangus


class Relay:
    def __init__(self, host, port, room_ttl=DEFAULT_TTL,
                 max_rooms=DEFAULT_MAX_ROOMS):
        self.host = host
        self.port = port
        self.room_ttl = room_ttl
        self.max_rooms = max_rooms
        self.rooms = {}              # kode -> Room (hanya room yang menunggu)
        self.lock = threading.Lock()
        self.server_sock = None
        self.running = False

    # ------------------------- util -------------------------

    def _new_code(self):
        """Kode 4 digit acak yang belum dipakai room menunggu."""
        for _ in range(50):
            code = "%04d" % random.randint(CODE_MIN, CODE_MAX)
            if code not in self.rooms:
                return code
        return None

    def _send_line(self, sock, text):
        sock.sendall((text + "\n").encode("ascii"))

    # ------------------------- setup phase -------------------------

    def _read_line(self, sock, buf):
        """Baca satu baris \\n dari sock, memakai buffer sisa `buf`
        (bytearray). Kembalikan (baris_str_tanpa_\\n | None bila EOF).
        Sisa byte yang terbaca lebih (kelebihan) tetap di buf — penting
        karena setelah PAIRED socket beralih ke mode forward mentah."""
        while True:
            idx = buf.find(b"\n")
            if idx >= 0:
                line = bytes(buf[:idx])
                del buf[:idx + 1]
                if len(line) > MAX_LINE:
                    raise ValueError("line too long")
                return line.decode("ascii", "replace").strip()
            if len(buf) > MAX_LINE:
                raise ValueError("line too long")
            try:
                data = sock.recv(CHUNK)
            except socket.timeout:
                raise TimeoutError("read timeout")
            if not data:
                return None
            buf += data

    def _close_quietly(self, sock):
        """Tutup satu socket fase setup (bukan pump) tanpa ribut."""
        try:
            sock.close()
        except OSError:
            pass

    def _handle_setup(self, sock, addr):
        """Satu client, fase setup. Loop perintah sampai client PAIRED
        (socket diserahkan ke pump), QUIT, atau disconnect.
        JOIN yang gagal (kode salah) TIDAK menutup koneksi — client
        boleh mencoba kode lain."""
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        buf = bytearray()
        # Batas waktu antar baris setup: user J2ME butuh waktu mengetik
        # kode room sebelum client mengirim JOIN.
        sock.settimeout(120)
        try:
            line = self._read_line(sock, buf)
            if line is None:
                self._close_quietly(sock)
                return
            if line != "HELLO " + PROTOCOL:
                self._send_line(sock, "ERR VERSION")
                self._close_quietly(sock)
                return
            self._send_line(sock, "OK HELLO")

            while True:
                line = self._read_line(sock, buf)
                if line is None:
                    self._close_quietly(sock)
                    return
                if line == "QUIT":
                    self._close_quietly(sock)
                    return
                if line == "LIST":
                    # v2: daftar room menunggu (discovery ala Bluetooth).
                    # Koneksi TETAP terbuka: client boleh LIST lagi, JOIN,
                    # atau QUIT. Room yang sudah PAIRED / hangus tidak muncul.
                    with self.lock:
                        codes = sorted(self.rooms.keys())
                    self._send_line(
                        sock, "ROOMS" + (" " + " ".join(codes) if codes else ""))
                    log.info("LIST dari %s -> %d room", addr, len(codes))
                    continue
                if line == "CREATE" or line.startswith("CREATE "):
                    # CREATE [kode]: host boleh meminta kode 4 digit
                    # tertentu (yang diketik pemain di UI game); tanpa
                    # kode = acak. _handle_create mengembalikan False
                    # bila ERR TAKEN (koneksi tetap terbuka, host boleh
                    # mencoba CREATE lagi); True bila koneksi selesai.
                    want = line[7:].strip() if line.startswith("CREATE ") else None
                    if self._handle_create(sock, addr, buf, want):
                        return
                    continue
                if line.startswith("JOIN "):
                    if self._handle_join(sock, addr, buf,
                                         line[5:].strip()):
                        return  # PAIRED, socket diserahkan ke pump
                    continue    # kode salah — client boleh coba lagi
                self._send_line(sock, "ERR BAD_CMD")
        except (ValueError, TimeoutError) as e:
            log.warning("setup %s: %s", addr, e)
            try:
                self._send_line(sock, "ERR BAD_CMD")
            except OSError:
                pass
            self._close_quietly(sock)
        except OSError as e:
            log.info("setup %s putus: %s", addr, e)
            self._close_quietly(sock)

    def _handle_create(self, sock, addr, buf, want=None):
        """Buat room. `want` = kode 4 digit yang diminta host (atau None
        = acak). Kembalikan True bila koneksi selesai (PAIRED / hangus /
        ditinggal / SERVER_FULL), False bila ERR TAKEN (koneksi tetap
        terbuka, host boleh mencoba CREATE lagi)."""
        with self.lock:
            if len(self.rooms) >= self.max_rooms:
                self._send_line(sock, "ERR SERVER_FULL")
                return True
            code = None
            if want is not None:
                if len(want) == 4 and want.isdigit() and want not in self.rooms:
                    code = want
                else:
                    self._send_line(sock, "ERR TAKEN")
                    return False
            else:
                code = self._new_code()
            if code is None:
                self._send_line(sock, "ERR SERVER_FULL")
                return True
            room = Room(code, sock, addr)
            self.rooms[code] = room
        log.info("CREATE room %s dari %s", code, addr)
        self._send_line(sock, "ROOM %s" % code)
        # Tunggu tamu: polling select() 0,5 dtk supaya disconnect host
        # saat menunggu bisa terdeteksi (bukan hanya lewat TTL).
        deadline = time.time() + self.room_ttl
        sock.settimeout(0)
        try:
            while time.time() < deadline:
                if room.paired.wait(0.5):
                    # Tamu sudah JOIN; _handle_join yang mengirim PAIRED
                    # ke kedua sisi dan menjalankan pump. Handler ini
                    # selesai — socket host dimiliki pump threads.
                    return True
                if room.gone:
                    return True
                r, _, _ = select.select([sock], [], [], 0)
                if r:
                    try:
                        peek = sock.recv(1, socket.MSG_PEEK)
                    except OSError:
                        break
                    if peek == b"":
                        break  # host menutup koneksi saat menunggu
                    # Host mengirim sesuatu (mis. QUIT): baca barisnya.
                    try:
                        line = self._read_line(sock, buf)
                    except (ValueError, TimeoutError, OSError):
                        break
                    if line is None or line == "QUIT":
                        break
                    try:
                        self._send_line(sock, "ERR BAD_CMD")
                    except OSError:
                        break
        finally:
            with self.lock:
                if self.rooms.get(code) is room and not room.paired.is_set():
                    del self.rooms[code]
            if not room.paired.is_set():
                log.info("room %s hangus/ditinggal host %s", code, addr)
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    sock.close()
                except OSError:
                    pass
        return True

    def _handle_join(self, sock, addr, buf, code):
        """Coba gabung ke room. Kembalikan True bila PAIRED (socket
        diserahkan ke pump), False bila gagal (koneksi tetap terbuka,
        client boleh mencoba kode lain)."""
        with self.lock:
            room = self.rooms.get(code)
            if room is None:
                self._send_line(sock, "ERR NO_ROOM")
                log.info("JOIN %s dari %s: room tidak ada", code, addr)
                return False
            # Room keluar dari registry begitu dipasangkan.
            del self.rooms[code]
            room.paired.set()
        log.info("PAIRED room %s: %s <-> %s", code, room.host_addr, addr)
        try:
            # Socket host masih non-blocking dari fase tunggu CREATE;
            # kembalikan ke blocking sebelum kirim PAIRED + pump.
            room.host_sock.settimeout(None)
            sock.settimeout(None)
            self._send_line(room.host_sock, "PAIRED")
            self._send_line(sock, "PAIRED")
        except OSError as e:
            log.warning("PAIRED room %s gagal kirim: %s", code, e)
            self._close_both(room.host_sock, sock)
            return True  # socket sudah ditutup, handler boleh selesai
        # Serahkan kedua socket ke pump threads (raw forwarding).
        # Sisa byte di buf (bila client tamu sudah mengirim data game
        # sebelum PAIRED — tidak seharusnya terjadi) diteruskan dulu.
        leftover = bytes(buf)
        self._start_pumps(room.host_sock, sock, code, leftover)
        return True

    # ------------------------- forwarding -------------------------

    def _start_pumps(self, sock_a, sock_b, code, leftover=b""):
        # Pump harus blocking: socket masih membawa timeout fase setup
        # (120 dtk) atau non-blocking (host saat menunggu CREATE) —
        # keduanya akan membunuh pump saat game sepi trafik.
        for s in (sock_a, sock_b):
            try:
                s.settimeout(None)
            except OSError:
                pass
        stats = {"a2b": 0, "b2a": 0}
        done = threading.Event()

        def pump(src, dst, key):
            try:
                if key == "a2b" and leftover:
                    dst.sendall(leftover)
                    stats[key] += len(leftover)
                while not done.is_set():
                    try:
                        data = src.recv(CHUNK)
                    except OSError:
                        break
                    if not data:
                        break
                    try:
                        dst.sendall(data)
                    except OSError:
                        break
                    stats[key] += len(data)
            finally:
                done.set()

        t1 = threading.Thread(target=pump, args=(sock_a, sock_b, "a2b"),
                              daemon=True, name="pump-%s-a2b" % code)
        t2 = threading.Thread(target=pump, args=(sock_b, sock_a, "b2a"),
                              daemon=True, name="pump-%s-b2a" % code)
        t1.start()
        t2.start()
        # Tunggu satu arah selesai, lalu tutup keduanya supaya arah
        # satunya juga berhenti (tidak ada setengah koneksi menggantung).
        t1.join()
        t2.join(timeout=2)
        self._close_both(sock_a, sock_b)
        log.info("room %s putus: %d byte A->B, %d byte B->A",
                 code, stats["a2b"], stats["b2a"])

    def _close_both(self, *socks):
        for s in socks:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass

    # ------------------------- server utama -------------------------

    def serve_forever(self):
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.bind((self.host, self.port))
        self.server_sock.listen(64)
        self.running = True
        log.info("relay jalan di %s:%d (TTL room %ds, maks %d room)",
                 self.host or "0.0.0.0", self.port,
                 self.room_ttl, self.max_rooms)
        try:
            while self.running:
                try:
                    conn, addr = self.server_sock.accept()
                except OSError:
                    break
                log.info("CONNECT %s", addr)
                t = threading.Thread(target=self._client_thread,
                                     args=(conn, addr), daemon=True)
                t.start()
        except KeyboardInterrupt:
            log.info("berhenti (Ctrl-C)")
        finally:
            self.running = False
            try:
                self.server_sock.close()
            except OSError:
                pass

    def _client_thread(self, conn, addr):
        try:
            self._handle_setup(conn, addr)
        except Exception as e:  # jangan biarkan satu client mematikan server
            log.warning("client %s error tak terduga: %r", addr, e)
            try:
                conn.close()
            except OSError:
                pass


def main(argv=None):
    ap = argparse.ArgumentParser(
        description="Relay server AoW2 Liberation of Peru (skeleton).")
    ap.add_argument("--host", default="0.0.0.0",
                    help="IP bind (default 0.0.0.0 = semua interface)")
    ap.add_argument("--port", type=int, default=DEFAULT_PORT,
                    help="port TCP (default %d)" % DEFAULT_PORT)
    ap.add_argument("--room-ttl", type=int, default=DEFAULT_TTL,
                    help="detik room menunggu tamu (default %d)" % DEFAULT_TTL)
    ap.add_argument("--max-rooms", type=int, default=DEFAULT_MAX_ROOMS,
                    help="maks room menunggu (default %d)" % DEFAULT_MAX_ROOMS)
    ap.add_argument("--log-file", default=None,
                    help="tulis log juga ke file ini")
    args = ap.parse_args(argv)

    handlers = [logging.StreamHandler(sys.stdout)]
    if args.log_file:
        handlers.append(logging.FileHandler(args.log_file))
    logging.basicConfig(level=logging.INFO, handlers=handlers,
                        format="%(asctime)s %(levelname)s %(message)s",
                        datefmt="%H:%M:%S")
    Relay(args.host, args.port, args.room_ttl, args.max_rooms
          ).serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())

# A modification from: 
# 1. Kathiravelu & Sarker (2017)
# 2. https://stackoverflow.com/questions/28840624/forking-server-in-python
# 3. ServerAsyn.py
# QTeam Quiz Server using AsyncIO (multi-team, num-clients)
#

import asyncio
import argparse

data_payload = 2048

# 10 pertanyaan
questions = [
    ("Ibukota negara Indonesia adalah?", "Jakarta"),
    ("Ibukota negara Malaysia adalah?", "Kuala Lumpur"),
    ("Ibukota negara Thailand adalah?", "Bangkok"),
    ("Ibukota negara Singapura adalah?", "Singapura"),
    ("Ibukota negara Vietnam adalah?", "Hanoi"),
    ("Ibukota negara Filipina adalah?", "Manila"),
    ("Ibukota negara Jepang adalah?", "Tokyo"),
    ("Ibukota negara Korea Selatan adalah?", "Seoul"),
    ("Ibukota negara India adalah?", "New Delhi"),
    ("Ibukota negara Australia adalah?", "Canberra"),
]

TEAM_SIZE = 2          # di-set lewat argumen
NUM_CLIENTS = 0        # di-set lewat argumen
POINTS_PER_CORRECT = 10

# ---- state global untuk permainan tim ----
client_counter = 0
total_clients_joined = 0
total_clients_done = 0

# team_id -> set(client_id)
team_members = {}
# team_id -> {client_id: score}
team_scores = {}
# team_id -> set(client_id yang sudah selesai)
team_done = {}
# team_id -> bonus poin (tim tercepat)
team_bonus = {}
# tim yang sudah lengkap semua anggotanya
completed_teams = set()
# tim yang pertama kali menyelesaikan quiz
first_finished_team = None

state_lock = asyncio.Lock()
all_clients_done = asyncio.Event()


async def handle_client(reader, writer):
    global client_counter, total_clients_joined, total_clients_done, first_finished_team

    addr = writer.get_extra_info("peername")
    client_ip = addr[0] if addr else "Unknown"

    # --- registrasi client & tim ---
    async with state_lock:
        # Jika jumlah client sudah mencapai NUM_CLIENTS, tolak dengan pesan ramah
        if NUM_CLIENTS > 0 and total_clients_joined >= NUM_CLIENTS:
            msg = (
                "Server sudah penuh, mohon menunggu.\n"
                "Silakan coba beberapa saat lagi.\n"
            )
            writer.write(msg.encode("utf-8"))
            await writer.drain()
            writer.close()
            await writer.wait_closed()
            print(f"Menolak koneksi ekstra dari {addr}: server penuh")
            return

        total_clients_joined += 1
        client_counter += 1
        client_id = client_counter

        # Bentuk tim berdasarkan urutan client masuk
        team_id = (client_id - 1) // TEAM_SIZE + 1
        team_members.setdefault(team_id, set()).add(client_id)

    print(f"Client baru {addr}, Anggota {client_id} di Tim {team_id}")

    # state lokal quiz
    question_index = 0
    score = 0
    num_questions = len(questions)
    quiz_finished = False

    # --- kirim welcome + pertanyaan pertama ---
    welcome = (
        "Selamat datang di QTeam Quiz (AsyncIO)!\n"
        f"IP anda: {client_ip}\n"
        f"Anda adalah Client {client_id} di Tim {team_id}.\n"
        f"Setiap tim terdiri dari {TEAM_SIZE} anggota.\n"
        f"Akan ada {num_questions} pertanyaan tentang ibukota negara.\n"
        f"Setiap jawaban BENAR bernilai {POINTS_PER_CORRECT} poin.\n\n"
    )
    first_q = (
        f"Pertanyaan 1 dari {num_questions}:\n"
        f"{questions[0][0]}\n"
        "Jawaban: "
    )
    try:
        writer.write((welcome + first_q).encode("utf-8"))
        await writer.drain()
    except Exception as e:
        print(f"Gagal mengirim welcome ke {addr}: {e}")
        writer.close()
        await writer.wait_closed()
        return

    try:
        while True:
            # tunggu jawaban dari client
            data = await reader.read(data_payload)
            if not data:
                print(f"Client {addr} disconnected")
                break

            msg = data.decode().strip()

            # kalau client kirim 'q' -> keluar
            if msg.lower() == "q":
                print(f"Client {addr} meminta keluar.")
                break

            # kalau kuis sudah selesai tapi client masih kirim sesuatu
            if quiz_finished:
                extra = (
                    "Kuis telah selesai. "
                    "Ketik 'q' lalu ENTER untuk menutup koneksi.\n"
                )
                writer.write(extra.encode("utf-8"))
                await writer.drain()
                continue

            # anggap pesan ini jawaban untuk pertanyaan ke-question_index
            question_text, correct_answer = questions[question_index]
            is_correct = msg.lower() == correct_answer.lower()

            if is_correct:
                score += POINTS_PER_CORRECT
                feedback = "Jawaban anda BENAR.\n"
            else:
                feedback = (
                    "Jawaban anda SALAH.\n"
                    f"Kunci jawaban yang benar: {correct_answer}\n"
                )

            question_index += 1

            # --- masih ada pertanyaan berikutnya ---
            if question_index < num_questions:
                next_q = (
                    f"\nPertanyaan {question_index + 1} dari {num_questions}:\n"
                    f"{questions[question_index][0]}\n"
                    "Jawaban: "
                )
                feedback += next_q

                writer.write(feedback.encode("utf-8"))
                await writer.drain()
                continue

            # --- ini adalah jawaban untuk pertanyaan terakhir ---
            async with state_lock:
                # simpan skor individu
                team_scores.setdefault(team_id, {})[client_id] = score

                # tandai client ini sudah selesai
                done_set = team_done.setdefault(team_id, set())
                done_set.add(client_id)
                total_clients_done += 1

                members = team_members.get(team_id, set())

                # cek apakah tim ini baru selesai lengkap
                team_finished_now = (
                    team_id not in completed_teams
                    and len(members) > 0
                    and len(done_set) == len(members)
                )

                if team_finished_now:
                    completed_teams.add(team_id)

                    # tim pertama yang selesai dapat bonus 10
                    if first_finished_team is None:
                        first_finished_team = team_id
                        team_bonus[team_id] = 10
                    else:
                        team_bonus.setdefault(team_id, 0)

                # kalau semua client yang diharapkan sudah join & selesai
                if (
                    NUM_CLIENTS > 0
                    and total_clients_joined >= NUM_CLIENTS
                    and total_clients_done >= NUM_CLIENTS
                ):
                    all_clients_done.set()

            # --- tunggu SEMUA client selesai sebelum hitung klasemen ---
            while True:
                async with state_lock:
                    team_complete = team_id in completed_teams
                    all_done = (
                        all_clients_done.is_set()
                        if NUM_CLIENTS > 0
                        else team_complete
                    )

                    if team_complete and all_done:
                        # salin skor tim sendiri
                        my_team_scores = dict(team_scores.get(team_id, {}))
                        bonus = team_bonus.get(team_id, 0)
                        my_team_total = sum(my_team_scores.values()) + bonus

                        # total setiap tim
                        all_team_totals = {}
                        for tid, scores_dict in team_scores.items():
                            t_bonus = team_bonus.get(tid, 0)
                            all_team_totals[tid] = sum(scores_dict.values()) + t_bonus

                        sorted_totals = sorted(
                            all_team_totals.items(),
                            key=lambda x: x[1],
                            reverse=True,
                        )
                        max_score = (
                            max(all_team_totals.values())
                            if all_team_totals
                            else 0
                        )
                        winners = [
                            tid
                            for tid, total in all_team_totals.items()
                            if total == max_score
                        ]
                        first_team = first_finished_team
                        break

                await asyncio.sleep(0.2)

            # --- susun laporan akhir untuk client ini ---
            report_lines = []
            report_lines.append("\n=== HASIL AKHIR TIM ===")
            report_lines.append(f"Tim Anda: Tim {team_id}")
            report_lines.append(
                f"Poin Anda (Anggota {client_id}): {score}"
            )
            report_lines.append("")
            report_lines.append("Rincian skor anggota tim:")

            for cid, sc in sorted(my_team_scores.items()):
                marker = " <= Anda" if cid == client_id else ""
                report_lines.append(f"- Anggota {cid}: {sc} poin{marker}")

            report_lines.append("")
            report_lines.append(f"Bonus kecepatan tim: {bonus} poin")
            report_lines.append(f"Total skor tim {team_id}: {my_team_total} poin")

            if first_team is not None:
                if team_id == first_team:
                    report_lines.append(
                        "Selamat! Tim Anda adalah tim pertama yang "
                        "menyelesaikan quiz dan mendapat bonus 10 poin."
                    )
                else:
                    report_lines.append(
                        f"Tim pertama yang menyelesaikan quiz adalah Tim {first_team}."
                    )

            report_lines.append("")
            report_lines.append("Klasemen antar tim:")

            for rank, (tid, total) in enumerate(sorted_totals, start=1):
                leader_mark = " <- tim Anda" if tid == team_id else ""
                first_mark = " (tim tercepat)" if tid == first_team else ""
                report_lines.append(
                    f"{rank}. Tim {tid}: {total} poin{first_mark}{leader_mark}"
                )

            report_lines.append("")
            if winners:
                if len(winners) == 1:
                    report_lines.append(
                        f"Pemenang pertandingan adalah Tim {winners[0]} "
                        f"dengan total {max_score} poin."
                    )
                else:
                    report_lines.append(
                        "Pertandingan berakhir SERI antara tim-tim berikut "
                        f"dengan total {max_score} poin:"
                    )
                    for tid in winners:
                        report_lines.append(f"- Tim {tid}")

            report_lines.append(
                "\nKetik 'q' lalu ENTER untuk menutup koneksi."
            )

            # gabungkan feedback jawaban terakhir + laporan akhir
            feedback += "\n" + "\n".join(report_lines)

            writer.write(feedback.encode("utf-8"))
            await writer.drain()
            quiz_finished = True
            # loop lanjut, menunggu 'q' dari client

    except Exception as e:
        print(f"Error saat menangani client {addr}: {e}")
    finally:
        writer.close()
        await writer.wait_closed()
        print(f"Connection to {addr} ditutup")


async def main():
    parser = argparse.ArgumentParser(
        description="QTeam Quiz Server using AsyncIO (multi-team)"
    )
    parser.add_argument("--host", action="store", dest="host", required=True)
    parser.add_argument("--port", action="store", dest="port", type=int, required=True)
    parser.add_argument(
        "--team-size",
        action="store",
        dest="team_size",
        type=int,
        default=2,
        help="Jumlah anggota per tim (default: 2)",
    )
    parser.add_argument(
        "--num-clients",
        action="store",
        dest="num_clients",
        type=int,
        required=True,
        help="Jumlah total client yang ikut (harus kelipatan team-size)",
    )
    args = parser.parse_args()

    global TEAM_SIZE, NUM_CLIENTS
    TEAM_SIZE = args.team_size
    NUM_CLIENTS = args.num_clients

    host = args.host
    port = args.port

    # sekadar warning jika tidak kelipatan
    if NUM_CLIENTS % TEAM_SIZE != 0:
        print(
            "PERINGATAN: num-clients sebaiknya kelipatan team-size "
            f"(num-clients={NUM_CLIENTS}, team-size={TEAM_SIZE})"
        )

    server = await asyncio.start_server(handle_client, host, port)
    addr = server.sockets[0].getsockname()
    print(f"Starting async quiz server on {addr}")
    print(f"TEAM_SIZE = {TEAM_SIZE}, NUM_CLIENTS = {NUM_CLIENTS}")

    async with server:
        print("Waiting to receive message from clients...")
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())

# Simulasi Algoritma Konsensus RAFT dengan Go dan HashiCorp Raft

Proyek ini adalah sebuah simulasi sederhana dari algoritma konsensus RAFT yang dibangun menggunakan bahasa pemrograman Go dan library `hashicorp/raft`.

Tujuan dari proyek ini adalah untuk mendemonstrasikan konsep-konsep inti dari RAFT secara visual dan interaktif, termasuk:
* **Leader Election**: Bagaimana sebuah leader dipilih secara demokratis saat cluster dimulai.
* **Log Replication**: Bagaimana perintah dari klien direplikasi secara konsisten ke semua node di dalam cluster.
* **Fault Tolerance**: (Dapat didemonstrasikan dengan mematikan salah satu node secara manual).

Simulasi ini mengimplementasikan sebuah *Finite State Machine (FSM)* sederhana berupa **Key-Value Store** yang berjalan di atas cluster RAFT 3-node.

---

## Fitur Utama

* ✅ **Cluster 3-Node**: Mensimulasikan lingkungan terdistribusi minimal yang fault-tolerant.
* ✅ **Implementasi FSM**: State machine berupa Key-Value store sederhana di dalam memori.
* ✅ **Leader Election Otomatis**: Cluster secara otomatis memilih leader saat startup.
* ✅ **Log Replication Konsisten**: Perintah `set` direplikasi ke mayoritas node sebelum dianggap *committed*.
* ✅ **CLI Interaktif**: Antarmuka baris perintah sederhana untuk menyimpan (`set`) dan mengambil (`get`) data dari cluster.

---

## Prasyarat

* **Go**: Versi 1.18 atau yang lebih baru.

---

## Instalasi & Setup

1.  **Clone repository ini:**
    ```bash
    git clone [https://github.com/semmidev/raft-simulation.git](https://github.com/semmidev/raft-simulation.git)
    cd NAMA_REPO_ANDA
    ```

2.  **Download dependensi:**
    Perintah ini akan secara otomatis mengunduh library `hashicorp/raft` yang dibutuhkan.
    ```bash
    go mod tidy
    ```

---

## Menjalankan Simulasi

Untuk menjalankan simulasi, cukup eksekusi file `main.go` dari terminal Anda.

```bash
go run .
```

Setelah dijalankan, Anda akan melihat log output dari ketiga node yang sedang memulai, melakukan pemilihan leader, dan menstabilkan cluster. Setelah beberapa saat, Anda akan disambut dengan prompt CLI interaktif.

**Contoh Output Startup:**
```text
2025/09/19 11:00:01 Memulai node: node1 di 127.0.0.1:7001
2025/09/19 11:00:01 Memulai node: node2 di 127.0.0.1:7002
2025/09/19 11:00:01 Memulai node: node3 di 127.0.0.1:7003
2025/09/19 11:00:01 Menunggu node pertama menjadi leader...
... (log pemilihan leader dari hashicorp/raft) ...
2025/09/19 11:00:04 Menerima permintaan untuk menambahkan peer node2 di 127.0.0.1:7002
2025/09/19 11:00:04 Peer node2 di 127.0.0.1:7002 berhasil ditambahkan ke cluster
2025/09/19 11:00:04 Menerima permintaan untuk menambahkan peer node3 di 127.0.0.1:7003
2025/09/19 11:00:04 Peer node3 di 127.0.0.1:7003 berhasil ditambahkan ke cluster
2025/09/19 11:00:04 Menunggu cluster stabil...

===================================
Cluster RAFT siap.
Contoh perintah:
  set mykey myvalue
  get mykey
  exit
===================================
(Leader: node1)>
```

---

## Cara Berinteraksi

Anda dapat berinteraksi dengan cluster melalui prompt yang tersedia.

### Menyimpan Data (`set`)

Perintah `set` akan dikirim ke node Leader, direplikasi ke mayoritas Follower, di-*commit*, lalu diterapkan ke FSM di semua node.

```
(Leader: node1)> set fruit apple
OK
(Leader: node1)> set city jakarta
OK
```

### Mengambil Data (`get`)

Perintah `get` membaca data langsung dari FSM milik node Leader.

```
(Leader: node1)> get fruit
apple
(Leader: node1)> get city
jakarta
(Leader: node1)> get unknownkey
(nil)
```

### Keluar dari Simulasi

```
(Leader: node1)> exit
```

---

## Catatan

* **Ini adalah Simulasi**: Kode ini dirancang untuk tujuan edukasi dan demonstrasi, bukan untuk digunakan di lingkungan produksi.
* **Penyimpanan In-Memory**: State machine (FSM) dan log RAFT disimpan di dalam memori. Semua data akan hilang jika program dihentikan. Sistem produksi akan menggunakan penyimpanan persisten seperti `raft-boltdb`.
* **Konsistensi Baca (`get`)**: Untuk kesederhanaan, perintah `get` melakukan *stale read* langsung dari leader. Untuk *strongly consistent read*, operasi baca juga harus melalui log RAFT.

---

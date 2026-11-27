# Wiki Big Data UTS

Project ini berisi implementasi UTS Big Data dengan alur Wikimedia EventStreams, Kafka, Apache Spark, SQLite, dan dashboard Streamlit.

## Tujuan UTS

Implementasi dibagi menjadi empat bagian:

1. Mengirim event perubahan Wikimedia ke Kafka dan menguji offset, throughput, serta pemulihan consumer.
2. Menganalisis snapshot menggunakan RDD, termasuk parsing, distribusi partisi, `reduceByKey`, `groupByKey`, lineage, dan cache.
3. Menganalisis data yang sama menggunakan DataFrame dan SQL, kemudian membandingkan query baseline dengan query yang dioptimalkan.
4. Menjalankan Structured Streaming dengan trigger 10 detik dan 30 detik, menyimpan hasil ke SQLite, serta menguji pemulihan dari checkpoint.

## Arsitektur

```text
Wikimedia EventStreams -> producer Python -> Kafka -> Spark -> SQLite -> Streamlit
```

Topic Kafka dan alamat broker tidak ditulis permanen di source code. Keduanya dibaca dari environment variable:

```powershell
$env:KAFKA_BOOTSTRAP = 'localhost:9092'
$env:KAFKA_TOPIC = 'wiki_recentchange_raw'
$env:ANON_SALT = '<random-secret-minimal-16-character>'
$env:WIKI_USER_AGENT = 'wiki-uts/1.0 contact@example.com'
```

Gunakan nilai broker yang sesuai dengan komputer master. Jangan commit nilai `ANON_SALT` asli ke repository.

## Kebutuhan perangkat lunak

- Python 3.10 atau lebih baru
- Apache Spark 4.1.3
- Apache Kafka 3.x atau broker yang kompatibel
- Java yang didukung oleh Spark 4.1.3
- Kafka topic `wiki_recentchange_raw`
- Shared storage untuk snapshot dan checkpoint jika Spark dijalankan pada beberapa worker

Pasang dependency Python:

```powershell
python -m pip install -r requirements.txt
```

## Menjalankan test

```powershell
python -m unittest discover -s tests -v
```

Test memeriksa normalisasi event, parsing SSE, perbandingan offset, ringkasan micro-batch, metrik shuffle, consumer recovery, dan checkpoint recovery.

## Script utama

### Kafka dan consumer

```powershell
python scripts/producer.py --minutes 10
python scripts/kafka_offsets.py --output results/offsets_before.json
python scripts/decoupling_consumer.py --db results/decoupling.sqlite
```

Script `compare_offsets.py`, `audit_decoupling.py`, dan `compare_decoupling.py` menghasilkan ringkasan untuk laporan.

### RDD

```powershell
python scripts/rdd_analysis.py `
  --input results/snapshot.jsonl `
  --output results/rdd_results.json
```

### DataFrame dan SQL

```powershell
python scripts/df_sql_analysis.py `
  --input results/snapshot.jsonl `
  --output results/df_results.json `
  --benchmark-repeats 3
```

### Structured Streaming

```powershell
python scripts/streaming_analysis.py `
  --trigger-seconds 10 `
  --checkpoint /shared/wiki_uts/checkpoint/stream_main `
  --db results/streaming.sqlite `
  --progress results/progress_10s.jsonl
```

Ringkasan trigger 10 detik dan 30 detik dapat dibuat dengan:

```powershell
python scripts/progress_summary.py `
  results/progress_10s.jsonl `
  results/progress_30s.jsonl `
  --output results/progress_summary.json
```

## Hasil pengujian

Folder `results/` sengaja disimpan dalam repository karena berisi bukti eksperimen UTS, antara lain:

- `offsets_comparison.json` untuk benchmark Kafka;
- `decoupling_comparison.json` untuk pause dan resume consumer;
- `rdd_results.json` untuk hasil RDD dan cache;
- `df_results.json` untuk hasil DataFrame dan SQL;
- `progress_summary.json` untuk perbandingan trigger streaming;
- `streaming_recovery_comparison.json` untuk uji checkpoint recovery;
- log producer, log streaming, SQLite, dan Spark event log untuk audit hasil.

Beberapa hasil menyimpan path lokal atau alamat jaringan internal karena berasal dari lingkungan praktikum. Sesuaikan atau sanitasi bagian tersebut sebelum membagikan repository ke publik jika diperlukan.

## Dashboard

Dashboard membaca SQLite dan hasil batch melalui environment variable:

```powershell
$env:STREAM_DB = 'results/streaming.sqlite'
$env:BATCH_DASHBOARD = 'dashboard/batch_results.json'
streamlit run dashboard/app.py
```

## Catatan reproduksi

Urutan eksperimen yang disarankan adalah membuat topic Kafka, menjalankan producer, membuat snapshot, menjalankan analisis RDD, menjalankan analisis DataFrame dan SQL, lalu menjalankan Structured Streaming. Untuk uji recovery, gunakan checkpoint yang sama ketika query dijalankan kembali. Hasil waktu dapat berubah karena kondisi broker, worker, cache, dan beban cluster.

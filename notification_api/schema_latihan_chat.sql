-- =====================================================================
--  [Materi 10] Kolom tambahan untuk latihan
--  Latihan B: messages.deleted_at  NULL = pesan normal, terisi = sudah dihapus.
--  Latihan E: messages.image_url   NULL = pesan teks, terisi = pesan gambar.
--  Jalankan SETELAH schema_chat.sql. Aman dijalankan berulang kali
--  (kolom dicek dulu lewat information_schema, sama seperti last_seen_at).
-- =====================================================================
USE kampus_notif;

SET @ada_kolom := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = 'kampus_notif' AND TABLE_NAME = 'messages' AND COLUMN_NAME = 'deleted_at'
);
SET @sql := IF(@ada_kolom = 0,
    'ALTER TABLE messages ADD COLUMN deleted_at DATETIME NULL AFTER created_at',
    'SELECT ''kolom deleted_at sudah ada'' AS info');
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ada_kolom := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = 'kampus_notif' AND TABLE_NAME = 'messages' AND COLUMN_NAME = 'image_url'
);
SET @sql := IF(@ada_kolom = 0,
    'ALTER TABLE messages ADD COLUMN image_url VARCHAR(255) NULL AFTER body',
    'SELECT ''kolom image_url sudah ada'' AS info');
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

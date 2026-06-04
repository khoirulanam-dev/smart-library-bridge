const mqtt = require("mqtt");
const { createClient } = require("@supabase/supabase-js");
require("dotenv").config({ path: [".env.local", ".env"] });

// --- 1. CONFIG SUPABASE ---
const supabaseUrl = process.env.SUPABASE_URL;
const supabaseKey = process.env.SUPABASE_SERVICE_ROLE_KEY;

if (!supabaseUrl || !supabaseKey) {
  console.error(
    "❌ Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY in smart-library-bridge/.env",
  );
  process.exit(1);
}

const supabase = createClient(supabaseUrl, supabaseKey);

// --- 2. CONFIG HIVEMQ ---
const options = {
  host: process.env.MQTT_HOST,
  port: Number(process.env.MQTT_PORT || 8883),
  protocol: process.env.MQTT_PROTOCOL || "mqtts",
  username: process.env.MQTT_USERNAME,
  password: process.env.MQTT_PASSWORD,
};

if (!options.host || !options.username || !options.password) {
  console.error("❌ Missing MQTT configuration in smart-library-bridge/.env");
  process.exit(1);
}

const client = mqtt.connect(options);

// Variabel Session (Global)
global.currentMhsId = null;

client.on("connect", () => {
  console.log("✅ Bridge Online: Master-Item Transaction System Active");
  client.subscribe("perpus/scan");
});

client.on("message", async (topic, message) => {
  try {
    const { uid } = JSON.parse(message.toString());
    const cleanUID = uid.toUpperCase();
    console.log(`\n--- 📡 SIGNAL DETECTED: ${cleanUID} ---`);

    // STEP 1: IDENTIFIKASI MAHASISWA
    const { data: mhs, error: mhsError } = await supabase
      .from("mahasiswa")
      .select("*")
      .eq("uid_kartu", cleanUID)
      .maybeSingle();

    if (mhsError) throw mhsError;

    if (mhs) {
      console.log(`👤 USER: ${mhs.nama}`);

      // Cek apakah mahasiswa ini masih meminjam buku (Security Check)
      const { data: activeLoan, error: activeLoanError } = await supabase
        .from("transaksi")
        .select("*, buku_item(buku_master(judul))")
        .eq("mahasiswa_id", mhs.id)
        .eq("status", "pinjam")
        .maybeSingle();

      if (activeLoanError) throw activeLoanError;

      if (activeLoan) {
        client.publish("perpus/feedback", "Balikin buku dulu!");

        // Kirim Log Error ke Dashboard
        const { error: logError } = await supabase.from("logs").insert([
          {
            pesan: `ACCESS_DENIED: ${mhs.nama} belum mengembalikan buku '${activeLoan.buku_item.buku_master.judul}'.`,
            tipe: "error",
          },
        ]);

        if (logError) throw logError;

        console.log(`⚠️  BLOCKED: ${mhs.nama} has unreturned item.`);
        global.currentMhsId = null;
      } else {
        global.currentMhsId = mhs.id;
        client.publish("perpus/feedback", `Halo ${mhs.nama}, scan buku.`);
        console.log(`🔓 SESSION_OPEN: Waiting for book scan...`);
      }
      return;
    }

    // STEP 2: IDENTIFIKASI ITEM BUKU
    const { data: item, error: itemError } = await supabase
      .from("buku_item")
      .select("*, buku_master(id, judul, stok_tersedia)")
      .eq("uid_buku", cleanUID)
      .maybeSingle();

    if (itemError) throw itemError;

    if (item) {
      const masterId = item.master_id;
      const currentAvailable = item.buku_master.stok_tersedia;

      if (item.status === "pinjam") {
        // --- LOGIKA PENGEMBALIAN (RETURN) ---
        // 1. Update status unit fisik
        const { error: itemUpdateError } = await supabase
          .from("buku_item")
          .update({ status: "tersedia" })
          .eq("id", item.id);
        if (itemUpdateError) throw itemUpdateError;

        // 2. Tambah stok di Master (+1)
        const { error: masterUpdateError } = await supabase
          .from("buku_master")
          .update({ stok_tersedia: currentAvailable + 1 })
          .eq("id", masterId);
        if (masterUpdateError) throw masterUpdateError;

        // 3. Update status transaksi (Sangat penting: buku_item_id)
        const { error: trxUpdateError } = await supabase
          .from("transaksi")
          .update({ status: "kembali" })
          .eq("buku_item_id", item.id)
          .eq("status", "pinjam");
        if (trxUpdateError) throw trxUpdateError;

        client.publish("perpus/feedback", "Buku Kembali");
        console.log(`✅ RETURNED: ${item.buku_master.judul}`);
        global.currentMhsId = null;
      } else {
        // --- LOGIKA PEMINJAMAN (BORROW) ---
        if (global.currentMhsId) {
          if (currentAvailable <= 0) {
            client.publish("perpus/feedback", "Stok Habis!");
            console.log(`❌ OUT_OF_STOCK: ${item.buku_master.judul}`);
            return;
          }

          // 1. Update status unit fisik
          const { error: itemUpdateError } = await supabase
            .from("buku_item")
            .update({ status: "pinjam" })
            .eq("id", item.id);
          if (itemUpdateError) throw itemUpdateError;

          // 2. Kurangi stok di Master (-1)
          const { error: masterUpdateError } = await supabase
            .from("buku_master")
            .update({ stok_tersedia: currentAvailable - 1 })
            .eq("id", masterId);
          if (masterUpdateError) throw masterUpdateError;

          // 3. Catat Transaksi Baru (Gunakan buku_item_id)
          const { error: trxError } = await supabase.from("transaksi").insert([
            {
              mahasiswa_id: global.currentMhsId,
              buku_item_id: item.id, 
              status: "pinjam",
            },
          ]);

          if (trxError) throw trxError;

          client.publish("perpus/feedback", "Berhasil Pinjam");
          console.log(
            `🚀 BORROWED: ${item.buku_master.judul} assigned to student.`,
          );
          global.currentMhsId = null;
        } else {
          client.publish("perpus/feedback", "Tap Kartu Dulu");
          console.log("❌ NO_SESSION: Item scanned without student tap.");
        }
      }
      return;
    }

    // STEP 3: KARTU TIDAK DIKENAL
    client.publish("perpus/feedback", "Kartu tdk dikenal!");
    console.log(`❌ UNKNOWN: ${cleanUID}`);
  } catch (e) {
    console.error("⚠️ SYSTEM_ERROR:", e.message);
  }
});

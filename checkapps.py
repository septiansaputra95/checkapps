#================
# IMPORT
#================
from email.mime import message
import os
import sys
import numpy as np
import time
from datetime import timedelta, datetime
from time import sleep

import pandas as pd

import psycopg2
from psycopg2.errorcodes import UNIQUE_VIOLATION
from psycopg2 import errors
from psycopg2.extras import RealDictCursor
from core.config import db_username, db_password, db_host, db_name

today = datetime.now().date() # Ambil tanggal hari ini saja
# dataCheckApps = []

def get_db_connection():
    try:
        return psycopg2.connect(
            host=db_host,
            database=db_name,
            user=db_username,
            password=db_password
        )
    except Exception as e:
        print(f"Gagal koneksi ke database: {e}")
        return None
    
def queuelist(conn):
    # Ambil koneksi dari fungsi get_db_connection
    # conn = get_db_connection()
    
    # Jika koneksi gagal (None), langsung keluar dari fungsi
    if conn is None:
        print("Gagal menjalankan queuelist karena database tidak terhubung.")
        return None
    
    try:
        # 2. Buat Cursor (menggunakan RealDictCursor agar hasil fetch berupa dict)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # 3. Eksekusi Query Jumlah Data
        cur.execute("SELECT COUNT(*) as total FROM m_queue_lists")
        jumlah_queuelist = cur.fetchone()['total']
        
        # 4. Eksekusi Query Data Terakhir
        cur.execute("SELECT date FROM m_queue_lists ORDER BY date DESC LIMIT 1;")
        data_terakhir_queuelist = cur.fetchone()
        
        # Close cursor
        cur.close()
        
        #--- LOGIKA PENGECEKAN TANGGAL ---
        
        if data_terakhir_queuelist:
            # Pastikan kita hanya mengambil bagian tanggalnya saja (.date()) 
            # untuk dibandingkan dengan 'today'
            waktu_terakhir_queuelist = data_terakhir_queuelist['date']
            
            # Jika 'date' di DB berupa objek datetime, konversi ke date
            if isinstance(waktu_terakhir_queuelist, datetime):
                tgl_data = waktu_terakhir_queuelist.date()
            else:
                tgl_data = waktu_terakhir_queuelist 

            if tgl_data == today:
                keterangan_queuelist = "Data queuelist terupdate ✅"
            else:
                keterangan_queuelist = "Data queuelist tidak terupdate, IT Support cek server ❌"
        else:
            waktu_terakhir_queuelist = "Data queuelist Kosong"
            keterangan_queuelist = "Data queuelist tidak ditemukan (Tabel Kosong) ❌"

        # print(f"Total Queulist   : {jumlah_queuelist}")
        # print(f"Update Terakhir Queulist : {waktu_terakhir_queuelist}")
        # print(f"Status Queulist  : {keterangan_queuelist}")
        
        return {
            "jumlah_queuelist": jumlah_queuelist,
            "waktu_terakhir_queuelist": waktu_terakhir_queuelist,
            "keterangan_queuelist": keterangan_queuelist
        }

    except (Exception, psycopg2.DatabaseError) as error:
        print(f"Error: {error}")
    finally:
        if conn is not None:
            cur.close()
            # conn.close()


def stockcard(conn):
    # Ambil koneksi dari fungsi get_db_connection
    # conn = get_db_connection()
    
    # Jika koneksi gagal (None), langsung keluar dari fungsi
    if conn is None:
        print("Gagal menjalankan stockcard karena database tidak terhubung.")
        return None
    
    try:
        # 2. Buat Cursor (menggunakan RealDictCursor agar hasil fetch berupa dict)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # 3. Eksekusi Query Jumlah Data
        cur.execute("SELECT COUNT(*) as total FROM m_stock_cards_sel;")
        jumlah_data_stockcard = cur.fetchone()['total']
        
        # 4. Eksekusi Query Data Terakhir
        cur.execute("SELECT transaction_date FROM m_stock_cards_sel ORDER BY transaction_date DESC LIMIT 1;")
        data_terakhir_stockcard = cur.fetchone()
        
        # Close cursor
        cur.close()
        
        #--- LOGIKA PENGECEKAN TANGGAL ---
        
        if data_terakhir_stockcard:
            # Pastikan kita hanya mengambil bagian tanggalnya saja (.date()) 
            # untuk dibandingkan dengan 'today'
            waktu_terakhir_stockcard = data_terakhir_stockcard['transaction_date']
            
            # Jika 'date' di DB berupa objek datetime, konversi ke date
            if isinstance(waktu_terakhir_stockcard, datetime):
                tgl_data = waktu_terakhir_stockcard.date()
            else:
                tgl_data = waktu_terakhir_stockcard 

            if tgl_data == today:
                keterangan_stockcard = "Data stockcards terupdate ✅"
            else:
                keterangan_stockcard = "Data stockcards tidak terupdate, IT Support cek server ❌"
        else:
            waktu_terakhir_stockcard = "Data stockcards Kosong "
            keterangan_stockcard = "Data stockcards tidak ditemukan (Tabel Kosong) ❌"

        # print(f"Total StockCards   : {jumlah_data_stockcard}")
        # print(f"Update Terakhir StockCards : {waktu_terakhir_stockcard}")
        # print(f"Status StockCards  : {keterangan_stockcard}")
        
        return {
            "jumlah_data_stockcard": jumlah_data_stockcard,
            "waktu_terakhir_stockcard": waktu_terakhir_stockcard,
            "keterangan_stockcard": keterangan_stockcard
        }

    except (Exception, psycopg2.DatabaseError) as error:
        print(f"Error: {error}")
    finally:
        if conn is not None:
            cur.close()
            # conn.close()


def goodreceiveheader(conn):
    if conn is None:
        print("Gagal menjalankan stockcard karena database tidak terhubung.")
        return None
    
    try:
        # 2. Buat Cursor (menggunakan RealDictCursor agar hasil fetch berupa dict)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # 3. Eksekusi Query Jumlah Data
        cur.execute("SELECT COUNT(*) as total FROM m_good_receive_headers_sel")
        jumlah_data_goodreceiveheader = cur.fetchone()['total']
        
        # 4. Eksekusi Query Data Terakhir
        cur.execute("SELECT receive_date FROM m_good_receive_headers_sel ORDER BY receive_date DESC LIMIT 1;")
        data_terakhir_goodreceiveheader = cur.fetchone()
        
        # Close cursor
        cur.close()
        
        if data_terakhir_goodreceiveheader:
            # Pastikan kita hanya mengambil bagian tanggalnya saja (.date()) 
            # untuk dibandingkan dengan 'today'
            waktu_terakhir_goodreceiveheader = data_terakhir_goodreceiveheader['receive_date']
            
            # Jika 'date' di DB berupa objek datetime, konversi ke date
            if isinstance(waktu_terakhir_goodreceiveheader, datetime):
                tgl_data = waktu_terakhir_goodreceiveheader.date()
            else:
                tgl_data = waktu_terakhir_goodreceiveheader

            if tgl_data == today:
                keterangan_goodreceiveheader = "Data good receive headers terupdate ✅"
            else:
                keterangan_goodreceiveheader = "Data good receive headers tidak terupdate, IT Support cek server ❌"
        else:
            waktu_terakhir_goodreceiveheader = "Data good receive headers Kosong "
            keterangan_goodreceiveheader = "Data good receive headers tidak ditemukan (Tabel Kosong) ❌"

        # print(f"Total Good Receive Headers   : {jumlah_data_goodreceiveheader}")
        # print(f"Update Terakhir Good Receive Headers : {waktu_terakhir_goodreceiveheader}")
        # print(f"Status Good Receive Headers  : {keterangan_goodreceiveheader}")

        return {
            "jumlah_data_goodreceiveheader": jumlah_data_goodreceiveheader,
            "waktu_terakhir_goodreceiveheader": waktu_terakhir_goodreceiveheader,
            "keterangan_goodreceiveheader": keterangan_goodreceiveheader
        }

    except (Exception, psycopg2.DatabaseError) as error:
        print(f"Error: {error}")
    finally:
        if conn is not None:
            cur.close()
            # conn.close()


def goodreceivedetail(conn):
    if conn is None:
        print("Gagal menjalankan stockcard karena database tidak terhubung.")
        return None
    
    try:
        # 2. Buat Cursor (menggunakan RealDictCursor agar hasil fetch berupa dict)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # 3. Eksekusi Query Jumlah Data
        cur.execute("SELECT COUNT(*) as total FROM m_good_receive_details_sel")
        jumlah_data_goodreceivedetail = cur.fetchone()['total']
        
        # 4. Eksekusi Query Data Terakhir
        cur.execute("SELECT transaction_date FROM m_good_receive_details_sel ORDER BY transaction_date DESC LIMIT 1;")
        data_terakhir_goodreceivedetail = cur.fetchone()
        
        # Close cursor
        cur.close()
        
        if data_terakhir_goodreceivedetail:
            # Pastikan kita hanya mengambil bagian tanggalnya saja (.date()) 
            # untuk dibandingkan dengan 'today'
            waktu_terakhir_goodreceivedetail = data_terakhir_goodreceivedetail['transaction_date']
            
            # Jika 'date' di DB berupa objek datetime, konversi ke date
            if isinstance(waktu_terakhir_goodreceivedetail, datetime):
                tgl_data = waktu_terakhir_goodreceivedetail.date()
            else:
                tgl_data = waktu_terakhir_goodreceivedetail

            if tgl_data == today:
                keterangan_goodreceivedetail = "Data good receive details terupdate ✅"
            else:
                keterangan_goodreceivedetail = "Data good receive details tidak terupdate, IT Support cek server ❌"
        else:
            waktu_terakhir_goodreceivedetail = "Data good receive details Kosong "
            keterangan_goodreceivedetail = "Data good receive details tidak ditemukan (Tabel Kosong) ❌"

        # print(f"Total Good Receive Details   : {jumlah_data_goodreceivedetail}")
        # print(f"Update Terakhir Good Receive Details : {waktu_terakhir_goodreceivedetail}")
        # print(f"Status Good Receive Details  : {keterangan_goodreceivedetail}")

        return {
            "jumlah_data_goodreceivedetail": jumlah_data_goodreceivedetail,
            "waktu_terakhir_goodreceivedetail": waktu_terakhir_goodreceivedetail,
            "keterangan_goodreceivedetail": keterangan_goodreceivedetail
        }

    except (Exception, psycopg2.DatabaseError) as error:
        print(f"Error: {error}")
    finally:
        if conn is not None:
            cur.close()
            # conn.close()


def antrianonline(conn):
    if conn is None:
        print("Gagal menjalankan stockcard karena database tidak terhubung.")
        return None
    
    try:
        # 2. Buat Cursor (menggunakan RealDictCursor agar hasil fetch berupa dict)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # 3. Eksekusi Query Jumlah Data
        cur.execute("SELECT COUNT(*) as totalantrian FROM m_antrian_tanggals WHERE tanggal = CURRENT_DATE")
        jumlah_data_antrian = cur.fetchone()['totalantrian']
        
        cur.execute("SELECT COUNT(*) as totalantrian_batal FROM m_antrian_tanggals WHERE tanggal = CURRENT_DATE AND status = 'Batal'")
        jumlah_data_antrian_batal = cur.fetchone()['totalantrian_batal']

        cur.execute("SELECT COUNT(*) as totalantrian_belum_dilayani FROM m_antrian_tanggals WHERE tanggal = CURRENT_DATE AND status = 'Belum dilayani'")
        jumlah_data_antrian_belum_dilayani = cur.fetchone()['totalantrian_belum_dilayani']

        cur.execute("SELECT COUNT(*) as totalantrian_selesai_dilayani FROM m_antrian_tanggals WHERE tanggal = CURRENT_DATE AND status = 'Selesai dilayani'")
        jumlah_data_antrian_selesai_dilayani = cur.fetchone()['totalantrian_selesai_dilayani']

        cur.execute("SELECT COUNT(*) as totalsep FROM m_s_e_p_s WHERE tglsep::date = CURRENT_DATE")
        jumlah_data_sep = cur.fetchone()['totalsep']

        cur.execute("SELECT COUNT(*) as totalsepselisih FROM m_s_e_p_selisihs WHERE tglsep::date = CURRENT_DATE")
        jumlah_data_sep_selisih = cur.fetchone()['totalsepselisih']

        cur.close()

        # print(f"Tanggal   : {today}")
        # print(f"Jumlah Antrian   : {jumlah_data_antrian}")
        # print(f"Jumlah Antrian Batal : {jumlah_data_antrian_batal}")
        # print(f"Jumlah Antrian Belum Dilayani : {jumlah_data_antrian_belum_dilayani}")
        # print(f"Jumlah Antrian Selesai Dilayani : {jumlah_data_antrian_selesai_dilayani}")
        # print(f"Jumlah SEP : {jumlah_data_sep}")
        # print(f"Jumlah SEP Selisih : {jumlah_data_sep_selisih}")

        return {
            "jumlah_data_antrian": jumlah_data_antrian,
            "jumlah_data_antrian_batal": jumlah_data_antrian_batal,
            "jumlah_data_antrian_belum_dilayani": jumlah_data_antrian_belum_dilayani,
            "jumlah_data_antrian_selesai_dilayani": jumlah_data_antrian_selesai_dilayani,
            "jumlah_data_sep": jumlah_data_sep,
            "jumlah_data_sep_selisih": jumlah_data_sep_selisih
        }

    except (Exception, psycopg2.DatabaseError) as error:
        print(f"Error: {error}")
    finally:
        if conn is not None:
            cur.close()
            # conn.close()

def kirimNotifikasi(hasil_queuelist, hasil_stock, hasil_goodreceiveheader, hasil_goodreceivedetail, hasil_antrianonline):
# def kirimNotifikasi(hasil_queuelist):
    # print(f"Jumlah Queulist: {hasil_queuelist['jumlah_queuelist']}")
    # print(f"Status Queulist: {hasil_queuelist['keterangan_queuelist']}")
    # print(f"dari def kirim notifikasi Status Queulist: {hasil_queuelist['keterangan_queuelist']}")

    # sys.exit(1)
    
    pesan = f"""
====================================
LAPORAN MONITORING SISTEM ({today})
====================================

QUELIST:
    Jumlah: {hasil_queuelist['jumlah_queuelist']}
    Update Terakhir: {hasil_queuelist['waktu_terakhir_queuelist']}
    Keterangan: {hasil_queuelist['keterangan_queuelist']}

STOCKCARD:
    Jumlah: {hasil_stock['jumlah_data_stockcard']}
    Update Terakhir: {hasil_stock['waktu_terakhir_stockcard']}
    Keterangan: {hasil_stock['keterangan_stockcard']}

GOOD RECEIVE HEADER:
    Jumlah: {hasil_goodreceiveheader['jumlah_data_goodreceiveheader']}
    Update Terakhir: {hasil_goodreceiveheader['waktu_terakhir_goodreceiveheader']}
    Keterangan: {hasil_goodreceiveheader['keterangan_goodreceiveheader']}

GOOD RECEIVE DETAILS:
    Jumlah: {hasil_goodreceivedetail['jumlah_data_goodreceivedetail']}  
    Update Terakhir: {hasil_goodreceivedetail['waktu_terakhir_goodreceivedetail']} 
    Keterangan: {hasil_goodreceivedetail['keterangan_goodreceivedetail']}

ANTRIAN ONLINE:
    Jumlah Total Antrian: {hasil_antrianonline['jumlah_data_antrian']}
    Jumlah Antrian Batal: {hasil_antrianonline['jumlah_data_antrian_batal']}
    Jumlah Antrian Selesai: {hasil_antrianonline['jumlah_data_antrian_selesai_dilayani']}
    Jumlah Antrian Belum Dilayani: {hasil_antrianonline['jumlah_data_antrian_belum_dilayani']}
    Jumlah SEP: {hasil_antrianonline['jumlah_data_sep']}
    Jumlah Selisih SEP: {hasil_antrianonline['jumlah_data_sep_selisih']}
====================================
    """
    # Print di sini agar variabel 'pesan' sudah terisi
    try:
        cur = conn.cursor(cursor_factory=RealDictCursor)
        cur.execute("SELECT * FROM m_user_reports WHERE apps_name = 'checkApps'")
        dataCheckApps  = cur.fetchall()
        for user in dataCheckApps:
            # Mencetak kolom 'name' dari setiap baris yang ditemukan
            print(f"- {user['name']}")
            sqlInsert = "INSERT INTO whatsapp_multis (wa_no, wa_text) VALUES (%s, %s)"
            valInsert = (user['whatsapp_number'], pesan)
            cur.execute(sqlInsert, valInsert)
            conn.commit()
            print(f"Pesan notifikasi berhasil dikirim ke {user['name']} ({user ['whatsapp_number']})")
        cur.close()
        print(pesan)
        return pesan
    
    except (Exception, psycopg2.DatabaseError) as error:
        print(f"Error: {error}")
    finally:
        if conn is not None:
            cur.close()
    

if __name__ == "__main__":
    conn = get_db_connection()
    if conn:
        try:
            hasil_queuelist = queuelist(conn)
            hasil_stock = stockcard(conn)
            hasil_goodreceiveheader = goodreceiveheader(conn)
            hasil_goodreceivedetail = goodreceivedetail(conn)
            hasil_antrianonline = antrianonline(conn)
            kirimNotifikasi(hasil_queuelist, hasil_stock, hasil_goodreceiveheader, hasil_goodreceivedetail, hasil_antrianonline)

            # kirimNotifikasi(hasil_queuelist)
        finally:
            conn.close() # <--- Cukup di sini saja
            print("Koneksi Utama Ditutup.")
       
    # hasil_queuelist = queuelist(conn)
    # hasil_stock = stockcard(conn)
    # hasil_goodreceiveheader = goodreceiveheader(conn)
    # hasil_goodreceivedetail = goodreceivedetail(conn)
    # hasil_antrianonline = antrianonline(conn)
    # kirimNotifikasi(hasil_queuelist, hasil_stock, hasil_goodreceiveheader, hasil_goodreceivedetail, hasil_antrianonline)
    # print(f"Status Queulist: {hasil_queuelist['keterangan_queuelist']}")
    # print(f"Status StockCards: {hasil_stock['keterangan_stockcard']}")
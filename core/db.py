import psycopg2
from psycopg2.errorcodes import UNIQUE_VIOLATION
from psycopg2 import errors
from psycopg2.extras import RealDictCursor
from core.config import conn_str

def getConnection():

    """Buat koneksi PostgreSQL dan return objek connection."""
    try:
        conn = psycopg2.connect(conn_str)
        cursor = conn.cursor()
        return conn
    except Exception as e:
        print("❌ Gagal koneksi ke database:", e)
        raise

def queuelist():
    """Fetch data dari m_queue_lists: jumlah data dan data terakhir (DESC)."""
    try:
        conn = getConnection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        # Query 1: COUNT untuk menghitung jumlah data
        cursor.execute("SELECT COUNT(*) FROM m_queue_lists")
        count_result = cursor.fetchone()
        total_count = count_result['count'] if count_result else 0

        # Query 2: SELECT * FROM m_queue_lists ORDER BY DESC LIMIT 1
        cursor.execute("SELECT * FROM m_queue_lists ORDER BY id DESC LIMIT 1")
        latest_data = cursor.fetchone()

        cursor.close()
        conn.close()

        return {
            'total_count': total_count,
            'latest_data': latest_data
        }

    except Exception as e:
        print("❌ Error fetching queue list data:", e)
        raise

"""
Layanan data IKLIM (Stasiun Samarinda) — NeonDB.
Dipakai oleh route /api/iklim/* di app.py.

Nama kolom di tabel Neon dicari OTOMATIS dari daftar kandidat di SPEC_AGREGAT
(huruf besar/kecil tidak berpengaruh). Jika nama kolom Anda berbeda, cukup
tambahkan nama itu ke daftar kandidat yang sesuai — tidak perlu ubah kode lain.
Cek kolom yang terbaca lewat:  /api/iklim/skema
"""
import re
from collections import Counter
from sqlalchemy import text

NILAI_TIDAK_VALID = (8888, 9999)          # 9999 = tidak ada data, 8888 = tidak terukur
MAKS_RENTANG_TAHUN = 10

ARAH_8 = ['Utara', 'Timur Laut', 'Timur', 'Tenggara',
          'Selatan', 'Barat Daya', 'Barat', 'Barat Laut']


class IklimError(Exception):
    """Kesalahan yang aman ditampilkan ke pengguna."""


# ─────────────────────────────────────────────────────────────────────────────
#  KONFIGURASI KOLOM  (key_hasil: (fungsi_agregat, [kandidat_kolom], regex_cadangan, label))
# ─────────────────────────────────────────────────────────────────────────────
_P_TUNGGAL = ['qff', 'tekanan_udara', 'tekanan', 'pressure', 'p']

SPEC_AGREGAT = {
    'p': ('iklim_tekanan_udara', {
        'p_max': ('MAX', ['p_max', 'pmax', 'tekanan_max', 'qff_max', 'pressure_max'] + _P_TUNGGAL, None, 'Tekanan Maks'),
        'p_min': ('MIN', ['p_min', 'pmin', 'tekanan_min', 'qff_min', 'pressure_min'] + _P_TUNGGAL, None, 'Tekanan Min'),
        'p_avg': ('AVG', ['p_avg', 'pavg', 'tekanan_avg', 'tekanan_rata', 'qff_avg', 'qff_rata', 'pressure_avg'] + _P_TUNGGAL, None, 'Tekanan Rata-rata'),
    }),
    'ws': ('iklim_angin', {
        'ws_max': ('MAX', ['ws_max', 'ff_max', 'ff_x', 'kec_max'], None, 'Kecepatan angin Maks'),
        'ws_avg': ('AVG', ['ws_avg', 'ff_avg', 'kec_avg'], None, 'Kecepatan angin Rata-rata'),
    }),
    'ss': ('iklim_matahari', {
        'ss_avg': ('AVG', ['pct_8jam', 'pct_8_jam', 'pct8jam', 'pct_8', 'pct8', 'persen_8jam', 'pct_8h'],
                   r'pct.*8', 'Penyinaran (pct 8 jam)'),
    }),
    # khusus periode Bulanan: lama (jam) & persentase penyinaran 8 jam dan 12 jam (rata-rata harian)
    'mt': ('iklim_matahari', {
        's8_jam':  ('AVG', ['jml_8jam', 'jml_8_jam', 'jml8jam', 'jml_8'], r'jml.*8', 'Lama Penyinaran 8 Jam'),
        's12_jam': ('AVG', ['jml_12jam', 'jml_12_jam', 'jml12jam', 'jml_12'], r'jml.*12', 'Lama Penyinaran 12 Jam'),
        's8_pct':  ('AVG', ['pct_8jam', 'pct_8_jam', 'pct8jam', 'pct_8'], r'pct.*8', 'Persentase Penyinaran 8 Jam'),
        's12_pct': ('AVG', ['pct_12jam', 'pct_12_jam', 'pct12jam', 'pct_12'], r'pct.*12', 'Persentase Penyinaran 12 Jam'),
    }),
    'suhu': ('iklim_suhu', {
        't_max': ('MAX', ['tmax', 'tx', 't_max', 'suhu_max', 'suhu_maks', 'temp_max', 'tmaks'], None, 'Suhu Maks'),
        't_min': ('MIN', ['tmin', 'tn', 't_min', 'suhu_min', 'temp_min'], None, 'Suhu Min'),
        't_avg': ('AVG', ['tavg', 't_avg', 'suhu_avg', 'suhu_rata', 'suhu_rata_rata', 'tmean', 'tave'], None, 'Suhu Rata-rata'),
    }),
    'rh': ('iklim_rh', {
        'rh_max': ('MAX', ['rh_max', 'rhmax', 'rh_maks', 'rh_x', 'kelembaban_max', 'rh_avg', 'rh'], None, 'RH Maks'),
        'rh_min': ('MIN', ['rh_min', 'rhmin', 'rh_n', 'kelembaban_min', 'rh_avg', 'rh'], None, 'RH Min'),
        'rh_avg': ('AVG', ['rh_rata2', 'rh_rata_2', 'rh_rata', 'rh_rata_rata', 'rh_avg', 'rhavg', 'kelembaban_avg', 'rh', 'kelembaban'], None, 'RH Rata-rata'),
    }),
}

# kolom arah angin (modus dihitung dari nilai harian kolom ini)
TABEL_ARAH = 'iklim_angin'
KANDIDAT_ARAH = ['wind_dir_terbanyak', 'wd_terbanyak', 'dd_terbanyak', 'dir_terbanyak']

JENIS_TABEL = {
    'tekanan_angin_penyinaran': ['p', 'ws', 'ss'],
    'suhu_kelembaban': ['suhu', 'rh'],
}


# ─────────────────────────────────────────────────────────────────────────────
#  UTILITAS
# ─────────────────────────────────────────────────────────────────────────────
def nama_arah(derajat):
    """Klasifikasi 8 arah: Utara = 337,5° s.d. <22,5°, dst. (kelipatan 45°)."""
    d = float(derajat) % 360
    return ARAH_8[int(((d + 22.5) % 360) // 45)]


def _kolom_tabel(conn, tabel):
    rows = conn.execute(text(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = :t ORDER BY ordinal_position"
    ), {'t': tabel}).fetchall()
    cols = [r[0] for r in rows]
    if not cols:
        raise IklimError(f"Tabel '{tabel}' tidak ditemukan di database iklim.")
    return cols


def _pilih(cols, kandidat, regex=None):
    low = {c.lower(): c for c in cols}
    for k in kandidat:
        if k.lower() in low:
            return low[k.lower()]
    if regex:
        for lc, asli in low.items():
            if re.search(regex, lc):
                return asli
    return None


def _ekspr_waktu(cols, tabel):
    low = {c.lower(): c for c in cols}
    tgl = next((low[k] for k in ('tanggal', 'tgl', 'date', 'waktu') if k in low), None)
    if 'tahun' in low:
        ye = f'"{low["tahun"]}"'
    elif tgl:
        ye = f'EXTRACT(YEAR FROM "{tgl}")::int'
    else:
        raise IklimError(f"Tabel '{tabel}': kolom tahun/tanggal tidak ditemukan. Kolom tersedia: {', '.join(cols)}")
    if 'bulan' in low:
        me = f'"{low["bulan"]}"'
    elif tgl:
        me = f'EXTRACT(MONTH FROM "{tgl}")::int'
    else:
        raise IklimError(f"Tabel '{tabel}': kolom bulan/tanggal tidak ditemukan. Kolom tersedia: {', '.join(cols)}")
    return ye, me


def _agregat(conn, kode_spec, ta, tb, peringatan, sumber):
    """Return {(tahun, bulan): {key: nilai}} untuk satu tabel."""
    tabel, kolom_spec = SPEC_AGREGAT[kode_spec]
    cols = _kolom_tabel(conn, tabel)
    ye, me = _ekspr_waktu(cols, tabel)

    selects, ditemukan = [], []
    # RH: bila ada kolom per jam (rh_0700, rh_1300, rh_1800, ...) maka Maks/Min diambil
    # dari SELURUH kolom jam tsb pada seluruh tanggal di bulan itu.
    kolom_jam = [c for c in cols if re.fullmatch(r'rh_?\d{2,4}', c.lower())] if kode_spec == 'rh' else []
    jam_rh = {}
    for c in kolom_jam:
        jam_rh[re.fullmatch(r'rh_?(\d{2})\d{0,2}', c.lower()).group(1)] = c      # {'07': 'rh_0700', ...}
    for key, (fn, kandidat, regex, label) in kolom_spec.items():
        if key == 'rh_avg' and all(j in jam_rh for j in ('07', '13', '18')):
            c7, c13, c18 = jam_rh['07'], jam_rh['13'], jam_rh['18']
            sah = ' AND '.join(f'"{c}" IS NOT NULL AND "{c}" NOT IN {NILAI_TIDAK_VALID}' for c in (c7, c13, c18))
            selects.append(f'AVG((2 * "{c7}" + "{c13}" + "{c18}") / 4.0) FILTER (WHERE {sah}) AS "rh_avg"')
            ditemukan.append(key)
            sumber[key] = f'{tabel}: RH harian = (2 x {c7} + {c13} + {c18}) / 4, lalu dirata-rata per bulan'
            continue
        if kolom_jam and key in ('rh_max', 'rh_min'):
            agg, gabung = ('MAX', 'GREATEST') if key == 'rh_max' else ('MIN', 'LEAST')
            bagian = [f'{agg}("{c}") FILTER (WHERE "{c}" IS NOT NULL AND "{c}" NOT IN {NILAI_TIDAK_VALID})' for c in kolom_jam]
            selects.append(f'{gabung}({", ".join(bagian)}) AS "{key}"')
            ditemukan.append(key)
            sumber[key] = f'{tabel}.{" + ".join(kolom_jam)} ({"nilai terbesar" if agg == "MAX" else "nilai terkecil"} dari semua jam)'
            continue
        c = _pilih(cols, kandidat, regex)
        if c is None:
            peringatan.append(f"Tabel {tabel}: kolom untuk '{label}' tidak ditemukan "
                              f"(kolom tersedia: {', '.join(cols)}).")
            continue
        q = f'"{c}"'
        selects.append(f'{fn}({q}) FILTER (WHERE {q} IS NOT NULL AND {q} NOT IN {NILAI_TIDAK_VALID}) AS "{key}"')
        ditemukan.append(key)
        sumber[key] = f'{tabel}.{c}'
    if not selects:
        return {}

    sql = (f'SELECT {ye} AS thn, {me} AS bln, {", ".join(selects)} FROM "{tabel}" '
           f'WHERE {ye} BETWEEN :ta AND :tb GROUP BY 1, 2')
    hasil = {}
    for r in conn.execute(text(sql), {'ta': ta, 'tb': tb}).mappings():
        hasil[(int(r['thn']), int(r['bln']))] = {
            k: (None if r[k] is None else float(r[k])) for k in ditemukan}
    return hasil


def _modus_arah(conn, ta, tb, peringatan, sumber):
    """Return (per_bulan {(thn,bln): Counter}, per_tahun {thn: Counter})."""
    cols = _kolom_tabel(conn, TABEL_ARAH)
    ye, me = _ekspr_waktu(cols, TABEL_ARAH)
    c = _pilih(cols, KANDIDAT_ARAH, r'terbanyak')
    if c is None:
        peringatan.append(f"Tabel {TABEL_ARAH}: kolom arah angin terbanyak tidak ditemukan "
                          f"(kolom tersedia: {', '.join(cols)}).")
        return {}, {}
    q = f'"{c}"'
    sumber['wd_dom'] = f'{TABEL_ARAH}.{c} (modus per bulan)'
    sql = (f'SELECT {ye} AS thn, {me} AS bln, {q} AS deg, COUNT(*) AS n FROM "{TABEL_ARAH}" '
           f'WHERE {ye} BETWEEN :ta AND :tb AND {q} IS NOT NULL '
           f'AND {q} NOT IN {NILAI_TIDAK_VALID} AND {q} BETWEEN 0 AND 360 GROUP BY 1, 2, 3')
    per_bln, per_thn = {}, {}
    for r in conn.execute(text(sql), {'ta': ta, 'tb': tb}).mappings():
        d = float(r['deg'])
        d = 360.0 if d == 0 else d                      # 0° = 360° (Utara)
        k = (int(r['thn']), int(r['bln']))
        per_bln.setdefault(k, Counter())[d] += int(r['n'])
        per_thn.setdefault(k[0], Counter())[d] += int(r['n'])
    return per_bln, per_thn


def _modus(counter):
    """Nilai yang paling sering muncul; jika seri → derajat terkecil."""
    if not counter:
        return None
    m = max(counter.values())
    return min(d for d, n in counter.items() if n == m)


def _bulat(v, nd=1):
    return None if v is None else round(float(v), nd)


# ─────────────────────────────────────────────────────────────────────────────
#  PUBLIK
# ─────────────────────────────────────────────────────────────────────────────
def get_iklim_tahunan(engine, jenis, tahun_awal, tahun_akhir):
    if engine is None:
        raise IklimError('Database iklim belum dikonfigurasi (DATABASE_URL_IKLIM di .env).')
    if jenis not in JENIS_TABEL:
        raise IklimError('Jenis tabel tidak dikenal.')
    if tahun_akhir < tahun_awal:
        raise IklimError('Tahun Akhir tidak boleh lebih kecil dari Tahun Awal.')
    if tahun_akhir - tahun_awal + 1 > MAKS_RENTANG_TAHUN:
        raise IklimError(f'Rentang tahun maksimal {MAKS_RENTANG_TAHUN} tahun.')

    peringatan = []
    sumber_kolom = {}                 # {key: 'tabel.kolom'} -> ditampilkan ke pengguna
    sumber = {}                       # {(thn,bln): {key: nilai}}
    keys_angka = []
    with engine.connect() as conn:
        for kode in JENIS_TABEL[jenis]:
            for k, v in _agregat(conn, kode, tahun_awal, tahun_akhir, peringatan, sumber_kolom).items():
                sumber.setdefault(k, {}).update(v)
            keys_angka += list(SPEC_AGREGAT[kode][1].keys())
        arah_bln, arah_thn = ({}, {})
        if jenis == 'tekanan_angin_penyinaran':
            arah_bln, arah_thn = _modus_arah(conn, tahun_awal, tahun_akhir, peringatan, sumber_kolom)

    punya_arah = jenis == 'tekanan_angin_penyinaran'
    daftar_tahun = []
    for th in range(tahun_awal, tahun_akhir + 1):
        mentah = []
        for b in range(1, 13):
            row = {k: None for k in keys_angka}
            row.update(sumber.get((th, b), {}))
            if punya_arah:
                dom = _modus(arah_bln.get((th, b)))
                row['wd_dom'] = dom
                row['wd_pos'] = nama_arah(dom) if dom is not None else None
            mentah.append(row)

        rata = {}
        for k in keys_angka:
            vals = [r[k] for r in mentah if r[k] is not None]
            rata[k] = _bulat(sum(vals) / len(vals)) if vals else None
        if punya_arah:
            # Baris Rata-rata arah angin = MODUS dari seluruh kejadian harian dalam setahun
            dom = _modus(arah_thn.get(th))
            rata['wd_dom'] = dom
            rata['wd_pos'] = nama_arah(dom) if dom is not None else None

        bulan = []
        for r in mentah:
            h = {k: (_bulat(v) if k in keys_angka else v) for k, v in r.items()}
            bulan.append(h)
        ada = any(v is not None for r in bulan for k, v in r.items() if k != 'wd_pos')
        daftar_tahun.append({'tahun': th, 'ada_data': ada, 'bulan': bulan, 'rata': rata})

    # peringatan: kelompok data yang kosong pada tahun yang sebenarnya punya data lain
    NAMA_KELOMPOK = {'p': 'Tekanan Udara', 'ws': 'Kecepatan Angin', 'ss': 'Penyinaran Matahari',
                     'suhu': 'Suhu Udara', 'rh': 'Kelembaban Udara'}
    for kode in JENIS_TABEL[jenis]:
        keys = list(SPEC_AGREGAT[kode][1].keys())
        kosong = [t['tahun'] for t in daftar_tahun if t['ada_data']
                  and all(b.get(k) is None for b in t['bulan'] for k in keys)]
        if kosong:
            contoh = next((sumber_kolom[k] for k in keys if k in sumber_kolom), SPEC_AGREGAT[kode][0])
            peringatan.append(f"{NAMA_KELOMPOK[kode]} ({contoh}): tidak ada data valid pada tahun {', '.join(map(str, kosong))}.")

    return {'jenis': jenis, 'tahun_awal': tahun_awal, 'tahun_akhir': tahun_akhir,
            'stasiun': 'Samarinda', 'peringatan': peringatan, 'sumber': sumber_kolom, 'tahun': daftar_tahun}


def get_skema_iklim(engine):
    """Daftar kolom tiap tabel iklim_* (untuk memeriksa nama kolom)."""
    if engine is None:
        raise IklimError('Database iklim belum dikonfigurasi (DATABASE_URL_IKLIM di .env).')
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT table_name, column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name LIKE 'iklim\\_%' "
            "ORDER BY table_name, ordinal_position"
        )).fetchall()
    out = {}
    for t, c, d in rows:
        out.setdefault(t, []).append(f'{c} ({d})')
    return out


# ─────────────────────────────────────────────────────────────────────────────
#  WINDROSE  (kecepatan angin rata-rata × arah angin terbanyak, per bulan)
# ─────────────────────────────────────────────────────────────────────────────
MAKS_RENTANG_WINDROSE = 15

# Kelas kecepatan (knot) mengikuti WRPLOT: 1-4, 4-7, 7-11, 11-17, 17-21, >=22. Calm = < 1 knot.
KELAS_ANGIN = ['1 - 4', '4 - 7', '7 - 11', '11 - 17', '17 - 21', '>= 22']
BATAS_BAWAH_KELAS = [1, 4, 7, 11, 17, 22]

ARAH_8_KODE = [('N', 'Utara'), ('NE', 'Timur Laut'), ('E', 'Timur'), ('SE', 'Tenggara'),
          ('S', 'Selatan'), ('SW', 'Barat Daya'), ('W', 'Barat'), ('NW', 'Barat Laut')]


def _indeks_arah8(derajat):
    """8 sektor selebar 45°, berpusat di 0°, 45°, 90°, ... (Utara = 337,5° s.d. <22,5°)."""
    return int(((float(derajat) % 360) + 22.5) // 45) % 8


def _kelas_kecepatan(v):
    k = 0
    for i, b in enumerate(BATAS_BAWAH_KELAS):
        if v >= b:
            k = i
    return k


def get_iklim_windrose(engine, bulan, tahun_awal, tahun_akhir):
    if engine is None:
        raise IklimError('Database iklim belum dikonfigurasi (DATABASE_URL_IKLIM di .env).')
    if not 1 <= bulan <= 12:
        raise IklimError('Bulan tidak valid.')
    if tahun_akhir < tahun_awal:
        raise IklimError('Tahun Akhir tidak boleh lebih kecil dari Tahun Awal.')
    if tahun_akhir - tahun_awal + 1 > MAKS_RENTANG_WINDROSE:
        raise IklimError(f'Rentang tahun maksimal {MAKS_RENTANG_WINDROSE} tahun.')

    with engine.connect() as conn:
        cols = _kolom_tabel(conn, TABEL_ARAH)
        ye, me = _ekspr_waktu(cols, TABEL_ARAH)
        kc = _pilih(cols, SPEC_AGREGAT['ws'][1]['ws_avg'][1])
        kd = _pilih(cols, KANDIDAT_ARAH, r'terbanyak')
        if kc is None:
            raise IklimError(f"Tabel {TABEL_ARAH}: kolom kecepatan angin rata-rata tidak ditemukan "
                             f"(kolom tersedia: {', '.join(cols)}).")
        if kd is None:
            raise IklimError(f"Tabel {TABEL_ARAH}: kolom arah angin terbanyak tidak ditemukan "
                             f"(kolom tersedia: {', '.join(cols)}).")
        sql = (f'SELECT "{kc}" AS spd, "{kd}" AS deg, COUNT(*) AS n FROM "{TABEL_ARAH}" '
               f'WHERE {ye} BETWEEN :ta AND :tb AND {me} = :b '
               f'AND "{kc}" IS NOT NULL AND "{kc}" NOT IN {NILAI_TIDAK_VALID} GROUP BY 1, 2')
        rows = conn.execute(text(sql), {'ta': tahun_awal, 'tb': tahun_akhir, 'b': bulan}).fetchall()
        jumlah_baris = conn.execute(text(
            f'SELECT COUNT(*) FROM "{TABEL_ARAH}" WHERE {ye} BETWEEN :ta AND :tb AND {me} = :b'),
            {'ta': tahun_awal, 'tb': tahun_akhir, 'b': bulan}).scalar() or 0

    calm = 0
    cnt = [[0] * len(KELAS_ANGIN) for _ in range(8)]
    for spd, deg, n in rows:
        spd, n = float(spd), int(n)
        if spd < 0:
            continue
        if spd < 1:                                   # calm: arah tidak diperhitungkan
            calm += n
            continue
        if deg is None or float(deg) in NILAI_TIDAK_VALID or not 0 <= float(deg) <= 360:
            continue                                  # arah tidak valid -> data dilewati
        cnt[_indeks_arah8(deg)][_kelas_kecepatan(spd)] += n

    total = calm + sum(sum(r) for r in cnt)
    pct = (lambda n: round(n * 100.0 / total, 3)) if total else (lambda n: 0.0)
    arah = []
    for i, (kode, nama) in enumerate(ARAH_8_KODE):
        arah.append({'kode': kode, 'nama': nama, 'derajat': i * 45,
                     'kelas': [pct(x) for x in cnt[i]], 'total': pct(sum(cnt[i]))})
    per_kelas = [pct(sum(cnt[i][k] for i in range(8))) for k in range(len(KELAS_ANGIN))]
    dom = max(range(8), key=lambda i: sum(cnt[i])) if total else None

    return {'bulan': bulan, 'tahun_awal': tahun_awal, 'tahun_akhir': tahun_akhir, 'stasiun': 'Samarinda',
            'jumlah_data': total, 'jumlah_baris': int(jumlah_baris), 'kelas': KELAS_ANGIN, 'calm_pct': pct(calm), 'kelas_pct': per_kelas,
            'arah': arah, 'dominan': (arah[dom]['nama'] if dom is not None and sum(cnt[dom]) else None),
            'sumber': f'{TABEL_ARAH}.{kc} (kecepatan) + {TABEL_ARAH}.{kd} (arah)'}


# ─────────────────────────────────────────────────────────────────────────────
#  PERIODE BULANAN  (tabel horizontal: baris = jenis nilai, kolom = bulan; 1 tabel = 1 tahun)
# ─────────────────────────────────────────────────────────────────────────────
KANDIDAT_ARAH_MAKS = ['wind_dir', 'wd_max', 'dd_max', 'dir_max', 'wind_dir_max']   # arah saat kecepatan maksimum


def _baris(kode, label, key, desimal=1, tipe='angka', grup=None):
    return {'kode': kode, 'label': label, 'key': key, 'desimal': desimal, 'tipe': tipe, 'grup': grup or kode}


BULANAN = {
    'suhu': {'nama': 'Suhu Udara', 'judul': 'Suhu (°C)', 'sumber': ['suhu'], 'baris': [
        _baris('avg', 'Rata-rata', 't_avg'), _baris('max', 'Max', 't_max'), _baris('min', 'Min', 't_min')]},
    'kelembaban': {'nama': 'Kelembaban Udara', 'judul': 'Kelembaban (%)', 'sumber': ['rh'], 'baris': [
        _baris('avg', 'Rata-rata', 'rh_avg', 0), _baris('max', 'Max absolut', 'rh_max', 0), _baris('min', 'Min absolut', 'rh_min', 0)]},
    'tekanan_udara': {'nama': 'Tekanan Udara', 'judul': 'Tekanan Udara (mb)', 'sumber': ['p'], 'baris': [
        _baris('max', 'Maks', 'p_max'), _baris('min', 'Min', 'p_min'), _baris('avg', 'Rata-rata', 'p_avg')]},
    'angin': {'nama': 'Arah dan Kecepatan Angin', 'judul': 'Angin', 'sumber': ['ws'], 'baris': [
        _baris('arah', 'Arah Terbanyak', 'wd_nama', None, 'teks'),
        _baris('ws_avg', 'Kecepatan Rata-rata (knot)', 'ws_avg', 0),
        _baris('ws_max', 'Kecepatan Maksimum (knot)', 'ws_max', 0),
        _baris('arah_max', 'Arah Angin Max (pada bulan tsb)', 'wdmax_nama', None, 'teks')]},
    'penyinaran_matahari': {'nama': 'Penyinaran Matahari', 'judul': 'Penyinaran Matahari', 'sumber': ['mt'], 'baris': [
        _baris('s8_jam', 'Rata-rata Lama Penyinaran 8 Jam (jam)', 's8_jam', 1, 'angka', '8jam'),
        _baris('s12_jam', 'Rata-rata Lama Penyinaran 12 Jam (jam)', 's12_jam', 1, 'angka', '12jam'),
        _baris('s8_pct', 'Persentase Penyinaran 8 Jam (%)', 's8_pct', 1, 'angka', '8jam'),
        _baris('s12_pct', 'Persentase Penyinaran 12 Jam (%)', 's12_pct', 1, 'angka', '12jam')]},
}


def _arah_saat_maks(conn, ta, tb, peringatan, sumber):
    """{(thn, bln): derajat} = arah angin pada hari dengan kecepatan maksimum bulan itu."""
    cols = _kolom_tabel(conn, TABEL_ARAH)
    ye, me = _ekspr_waktu(cols, TABEL_ARAH)
    kc = _pilih(cols, SPEC_AGREGAT['ws'][1]['ws_max'][1])
    kd = next((c for k in KANDIDAT_ARAH_MAKS for c in cols if c.lower() == k), None)
    if kc is None or kd is None:
        peringatan.append(f"Tabel {TABEL_ARAH}: kolom kecepatan maksimum / arah saat kecepatan maksimum tidak ditemukan "
                          f"(kolom tersedia: {', '.join(cols)}).")
        return {}
    sumber['wdmax_nama'] = f'{TABEL_ARAH}.{kd} pada hari dengan {kc} tertinggi di bulan itu'
    sql = (f'SELECT {ye} AS thn, {me} AS bln, "{kc}" AS sp, "{kd}" AS wd, COUNT(*) AS n FROM "{TABEL_ARAH}" '
           f'WHERE {ye} BETWEEN :ta AND :tb AND "{kc}" IS NOT NULL AND "{kc}" NOT IN {NILAI_TIDAK_VALID} '
           f'GROUP BY 1, 2, 3, 4')
    per = {}
    for r in conn.execute(text(sql), {'ta': ta, 'tb': tb}).mappings():
        per.setdefault((int(r['thn']), int(r['bln'])), []).append((float(r['sp']), r['wd'], int(r['n'])))
    hasil = {}
    for k, rows in per.items():
        maks = max(sp for sp, _, _ in rows)
        cnt = Counter()
        for sp, wd, n in rows:
            if sp != maks or wd is None:
                continue
            d = float(wd)
            if d in NILAI_TIDAK_VALID or not 0 <= d <= 360:
                continue
            cnt[360.0 if d == 0 else d] += n
        if cnt:
            hasil[k] = _modus(cnt)
    return hasil


def get_iklim_bulanan(engine, parameter, nilai, tahun_awal, tahun_akhir, bulan_awal, bulan_akhir):
    if engine is None:
        raise IklimError('Database iklim belum dikonfigurasi (DATABASE_URL_IKLIM di .env).')
    cfg = BULANAN.get(parameter)
    if cfg is None:
        raise IklimError('Jenis data tidak dikenal.')
    if tahun_akhir < tahun_awal:
        raise IklimError('Tahun Akhir tidak boleh lebih kecil dari Tahun Awal.')
    if tahun_akhir - tahun_awal + 1 > MAKS_RENTANG_TAHUN:
        raise IklimError(f'Rentang tahun maksimal {MAKS_RENTANG_TAHUN} tahun.')
    if not (1 <= bulan_awal <= bulan_akhir <= 12):
        raise IklimError('Rentang bulan tidak valid.')
    baris = [b for b in cfg['baris'] if nilai in ('', 'all', None) or b['grup'] == nilai]
    if not baris:
        raise IklimError('Jenis nilai tidak dikenal.')

    peringatan, sumber_kolom, data = [], {}, {}
    perlu = {b['key'] for b in baris}
    with engine.connect() as conn:
        for kode in cfg['sumber']:
            for k, v in _agregat(conn, kode, tahun_awal, tahun_akhir, peringatan, sumber_kolom).items():
                data.setdefault(k, {}).update(v)
        arah_bln = _modus_arah(conn, tahun_awal, tahun_akhir, peringatan, sumber_kolom)[0] if 'wd_nama' in perlu else {}
        arah_mks = _arah_saat_maks(conn, tahun_awal, tahun_akhir, peringatan, sumber_kolom) if 'wdmax_nama' in perlu else {}

    nama_ = lambda d: None if d is None else ARAH_8_KODE[_indeks_arah8(d)][1]
    daftar = []
    for th in range(tahun_awal, tahun_akhir + 1):
        bl = []
        for b in range(bulan_awal, bulan_akhir + 1):
            src = data.get((th, b), {})
            row = {'bulan': b}
            for br in baris:
                if br['key'] == 'wd_nama':
                    row[br['kode']] = nama_(_modus(arah_bln.get((th, b))))
                elif br['key'] == 'wdmax_nama':
                    row[br['kode']] = nama_(arah_mks.get((th, b)))
                else:
                    row[br['kode']] = _bulat(src.get(br['key']), 3)
            bl.append(row)
        ada = any(r[br['kode']] is not None for r in bl for br in baris)
        daftar.append({'tahun': th, 'ada_data': ada, 'bulan': bl})

    return {'parameter': parameter, 'nilai': nilai, 'nama': cfg['nama'], 'judul': cfg['judul'],
            'tahun_awal': tahun_awal, 'tahun_akhir': tahun_akhir, 'bulan_awal': bulan_awal, 'bulan_akhir': bulan_akhir,
            'stasiun': 'Samarinda', 'peringatan': peringatan, 'sumber': sumber_kolom,
            'baris': [{k: br[k] for k in ('kode', 'label', 'desimal', 'tipe')} for br in baris], 'tahun': daftar}
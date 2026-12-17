"""
Campbell Scientific TOB3 Binary to TOA5 ASCII Converter

Converts TOB3 (.dat) binary data files from Campbell Scientific dataloggers
into the equivalent TOA5 comma-separated text format, matching the output
of Campbell's CardConvert utility.

TOB3 Binary Format Overview:
    - 6 text header lines (CRLF terminated), zero-padded to a block boundary
    - Data stored in fixed-size frames, each containing:
        - 12-byte frame header (4B seconds-since-1990 + 4B subseconds + 4B record number)
        - N bytes of record data (field values packed according to type definitions)
        - 4-byte frame footer (2B flags + 2B validation stamp)
    - Ring-buffer storage: only frames whose validation stamp matches the
      current stamp (from header line 1) contain current data

Supported data types: IEEE4B, IEEE4, FP4, IEEE8B, IEEE8, INT2, UINT2,
                      INT4, UINT4, BOOL, BOOL2, BOOL4, ASCII(N)

Usage:
    python tob3_to_toa5.py <input.dat> [<output.dat>]
    python tob3_to_toa5.py *.dat          # converts all non-TOA5 .dat files

If no output path is given, one is generated automatically:
    TOA5_<station>_<table>_<reccount>_<first_timestamp>.dat
"""

import csv
import glob
import io
import math
import os
import struct
import sys
from datetime import datetime, timedelta
from operator import itemgetter

# Base epoch for Campbell Scientific timestamps
CSI_EPOCH = datetime(1990, 1, 1)
# Microseconds between Unix epoch (1970-01-01) and CSI_EPOCH (1990-01-01)
_CSI_EPOCH_UNIX_US = 631_152_000_000_000

# Sub-second ticks per second by TOB3 time resolution string
_TICKS_PER_SEC = {
    "Sec100Usec": 10_000,
    "SecMsec": 1_000,
    "SecUsec": 1_000_000,
    "Sec10Usec": 100_000,
    "Sec10Msec": 100,
}

# Microseconds per subsecond tick by TOB3 time resolution string
_US_PER_TICK = {
    "Sec100Usec": 100,
    "SecMsec": 1_000,
    "SecUsec": 1,
    "Sec10Usec": 10,
    "Sec10Msec": 10_000,
}

# Format inference and alias tables for efficient export formats
_EXT_TO_FORMAT = {
    ".dat": "toa5",
    ".toa5": "toa5",
    ".parquet": "parquet",
    ".pq": "parquet",
    ".ipc": "ipc",
    ".feather": "ipc",
    ".arrow": "ipc",
    ".duckdb": "duckdb",
    ".sqlite": "sqlite",
    ".sqlite3": "sqlite",
    ".db": "sqlite",
    ".csv": "csv",
    ".ndjson": "ndjson",
    ".jsonl": "ndjson",
}

_FORMAT_ALIASES = {
    "toa5": "toa5",
    "parquet": "parquet",
    "pq": "parquet",
    "ipc": "ipc",
    "feather": "ipc",
    "arrow": "ipc",
    "duckdb": "duckdb",
    "sqlite": "sqlite",
    "sqlite3": "sqlite",
    "csv": "csv",
    "ndjson": "ndjson",
    "jsonl": "ndjson",
}

_FORMAT_DEFAULT_EXT = {
    "toa5": ".dat",
    "parquet": ".parquet",
    "ipc": ".ipc",
    "duckdb": ".duckdb",
    "sqlite": ".sqlite",
    "csv": ".csv",
    "ndjson": ".ndjson",
}

# Field kind constants for pre-compiled record schemas
_KIND_FLOAT4 = 0
_KIND_FLOAT8 = 1
_KIND_INT4 = 2
_KIND_INT2 = 3
_KIND_UINT = 4
_KIND_ASCII = 5


def parse_header(raw_bytes):
    """Parse the 6 TOB3 header lines from the raw file bytes.

    Returns:
        dict with keys: lines (list of lists), header_end (int byte offset),
        table_name, frame_size, validation_stamp, time_resolution,
        field_names, field_units, field_proc, field_types,
        record_size, records_per_frame, station_name, logger_model,
        serial_no, os_version, program_name, program_sig, creation_ts
    """
    pos = 0
    lines = []
    for _ in range(6):
        end = raw_bytes.index(b"\r\n", pos)
        line_text = raw_bytes[pos:end].decode("utf-8", errors="replace")
        fields = next(csv.reader(io.StringIO(line_text)))
        lines.append(fields)
        pos = end + 2

    # Line 0: file type info
    # "TOB3", station, logger_model, serial, os_version, program, prog_sig, creation_ts
    file_type = lines[0][0]
    if file_type != "TOB3":
        raise ValueError(f"Expected TOB3 file, got '{file_type}'")

    station_name = lines[0][1]
    logger_model = lines[0][2]
    serial_no = lines[0][3]
    os_version = lines[0][4]
    program_name = lines[0][5]
    program_sig = lines[0][6]
    creation_ts = lines[0][7] if len(lines[0]) > 7 else ""

    # Line 1: table metadata
    # table_name, interval, frame_size, intended_table_size, validation_stamp,
    # time_resolution, pad, pad, file_creation_seconds
    table_name = lines[1][0]
    frame_size = int(lines[1][2])
    validation_stamp = int(lines[1][4])
    time_resolution = lines[1][5].strip()

    # Lines 2-5: field names, units, processing, data types
    field_names = lines[2]
    field_units = lines[3]
    field_proc = lines[4]
    field_types = [t.strip() for t in lines[5]]

    # Compute record data size from types
    record_size = sum(_type_size(t) for t in field_types)

    # Frame layout: 12-byte header + data + 4-byte footer
    frame_overhead = 12 + 4  # header + footer
    data_per_frame = frame_size - frame_overhead
    records_per_frame = data_per_frame // record_size

    return {
        "lines": lines,
        "header_byte_end": pos,
        "table_name": table_name,
        "frame_size": frame_size,
        "validation_stamp": validation_stamp,
        "time_resolution": time_resolution,
        "field_names": field_names,
        "field_units": field_units,
        "field_proc": field_proc,
        "field_types": field_types,
        "record_size": record_size,
        "records_per_frame": records_per_frame,
        "station_name": station_name,
        "logger_model": logger_model,
        "serial_no": serial_no,
        "os_version": os_version,
        "program_name": program_name,
        "program_sig": program_sig,
        "creation_ts": creation_ts,
    }


def _type_size(dtype):
    """Return the byte size for a TOB3 data type string."""
    dtype_upper = dtype.upper()
    if dtype_upper in ("IEEE4B", "IEEE4", "FP4", "INT4", "UINT4", "LONG", "BOOL4"):
        return 4
    if dtype_upper in ("IEEE8B", "IEEE8"):
        return 8
    if dtype_upper in ("INT2", "UINT2", "BOOL2"):
        return 2
    if dtype_upper in ("BOOL", "BOOL1"):
        return 1
    if dtype_upper.startswith("ASCII("):
        return int(dtype_upper[6:].rstrip(")"))
    raise ValueError(f"Unknown data type: {dtype}")


def _decode_value(raw, dtype):
    """Decode a single field value from raw bytes according to its TOB3 type.

    Returns the decoded Python value (float, int, str, or None for NaN/invalid).
    """
    dtype_upper = dtype.upper()

    if dtype_upper in ("IEEE4B", "IEEE4", "FP4"):
        # Big-endian 4-byte IEEE 754 float (B suffix = big endian)
        val = struct.unpack(">f", raw)[0]
        if math.isnan(val) or math.isinf(val):
            return None  # Campbell NaN sentinel
        return val

    if dtype_upper in ("IEEE8B", "IEEE8"):
        val = struct.unpack(">d", raw)[0]
        if math.isnan(val) or math.isinf(val):
            return None
        return val

    if dtype_upper in ("INT4", "LONG"):
        val = struct.unpack(">i", raw)[0]
        # Campbell INT4 NaN sentinel: -2147483648 (0x80000000)
        if val == -2147483648:
            return None
        return val

    if dtype_upper == "UINT4":
        val = struct.unpack(">I", raw)[0]
        return val

    if dtype_upper == "INT2":
        val = struct.unpack(">h", raw)[0]
        if val == -32768:
            return None
        return val

    if dtype_upper == "UINT2":
        return struct.unpack(">H", raw)[0]

    if dtype_upper in ("BOOL", "BOOL1"):
        return struct.unpack("B", raw)[0]

    if dtype_upper == "BOOL2":
        return struct.unpack(">H", raw)[0]

    if dtype_upper == "BOOL4":
        return struct.unpack(">I", raw)[0]

    if dtype_upper.startswith("ASCII("):
        # Fixed-width ASCII string, null-terminated within the field
        text = raw.split(b"\x00")[0].decode("ascii", errors="replace")
        return text

    raise ValueError(f"Cannot decode type: {dtype}")


def _format_value(val, dtype):
    """Format a decoded value as a TOA5 CSV field string."""
    dtype_upper = dtype.upper()

    if val is None:
        return '"NAN"'

    if dtype_upper.startswith("ASCII("):
        return f'"{val}"'

    if dtype_upper in ("IEEE4B", "IEEE4", "FP4"):
        return f"{val:.7G}"

    if dtype_upper in ("IEEE8B", "IEEE8"):
        return f"{val:.15G}"

    # Integer types
    if isinstance(val, int):
        return str(val)

    return str(val)


def _format_subsec(subseconds, ticks_per_sec):
    """Format a non-zero subsecond tick count as a stripped fractional string (e.g. '.5')."""
    frac_seconds = subseconds / ticks_per_sec
    frac_str = f"{frac_seconds:.6f}".rstrip("0").rstrip(".")
    if frac_str.startswith("0"):
        frac_str = frac_str[1:]
    return frac_str


def _format_timestamp(seconds, subseconds, time_resolution):
    """Convert CSI epoch seconds + subseconds to a formatted timestamp string."""
    ts_str = (CSI_EPOCH + timedelta(seconds=seconds)).isoformat(" ")

    # Add sub-second precision if non-zero
    if subseconds != 0:
        ticks_per_sec = _TICKS_PER_SEC.get(time_resolution, 10_000)
        ts_str += _format_subsec(subseconds, ticks_per_sec)

    return ts_str


def _get_interval_seconds(interval_str):
    """Parse the interval string (e.g. '60 MIN', '100 MSEC') to seconds."""
    parts = interval_str.strip().split()
    if len(parts) != 2:
        return None
    amount = float(parts[0])
    unit = parts[1].upper()
    if unit in ("SEC", "SECONDS"):
        return amount
    if unit in ("MIN", "MINUTES"):
        return amount * 60
    if unit in ("HR", "HOUR", "HOURS"):
        return amount * 3600
    if unit == "MSEC":
        return amount / 1000.0
    if unit == "USEC":
        return amount / 1_000_000.0
    return None


def _compile_record_schema(field_types):
    """Pre-compile struct unpacker and formatting metadata for a TOB3 record layout.

    Packing all fields into a single big-endian ``struct.Struct`` lets each record
    be unpacked in one C call with zero per-field slicing or string dispatching.
    """
    struct_tokens = []
    fmt_specs = []
    kinds = []
    float_indices = []
    int4_indices = []
    int2_indices = []
    ascii_indices = []

    for idx, dtype in enumerate(field_types):
        u = dtype.upper()
        if u in ("IEEE4B", "IEEE4", "FP4"):
            struct_tokens.append("f")
            fmt_specs.append("%.7G")
            kinds.append(_KIND_FLOAT4)
            float_indices.append(idx)
        elif u in ("IEEE8B", "IEEE8"):
            struct_tokens.append("d")
            fmt_specs.append("%.15G")
            kinds.append(_KIND_FLOAT8)
            float_indices.append(idx)
        elif u in ("INT4", "LONG"):
            struct_tokens.append("i")
            fmt_specs.append("%d")
            kinds.append(_KIND_INT4)
            int4_indices.append(idx)
        elif u == "UINT4":
            struct_tokens.append("I")
            fmt_specs.append("%d")
            kinds.append(_KIND_UINT)
        elif u == "INT2":
            struct_tokens.append("h")
            fmt_specs.append("%d")
            kinds.append(_KIND_INT2)
            int2_indices.append(idx)
        elif u == "UINT2":
            struct_tokens.append("H")
            fmt_specs.append("%d")
            kinds.append(_KIND_UINT)
        elif u in ("BOOL", "BOOL1"):
            struct_tokens.append("B")
            fmt_specs.append("%d")
            kinds.append(_KIND_UINT)
        elif u == "BOOL2":
            struct_tokens.append("H")
            fmt_specs.append("%d")
            kinds.append(_KIND_UINT)
        elif u == "BOOL4":
            struct_tokens.append("I")
            fmt_specs.append("%d")
            kinds.append(_KIND_UINT)
        elif u.startswith("ASCII("):
            width = int(u[6:].rstrip(")"))
            struct_tokens.append(f"{width}s")
            fmt_specs.append('"%s"')
            kinds.append(_KIND_ASCII)
            ascii_indices.append(idx)
        else:
            raise ValueError(f"Cannot decode type: {dtype}")

    rec_struct = struct.Struct(">" + "".join(struct_tokens))
    data_fmt = ",".join(fmt_specs)
    # Fast numeric-only formatting path applies when no ASCII or signed-int
    # sentinel checks are needed (any NaN/Inf in %.7G/%.15G contains 'N').
    is_simple_numeric = not ascii_indices and not int4_indices and not int2_indices
    return {
        "struct": rec_struct,
        "data_fmt": data_fmt,
        "kinds": tuple(kinds),
        "float_indices": tuple(float_indices),
        "int4_indices": tuple(int4_indices),
        "int2_indices": tuple(int2_indices),
        "ascii_indices": tuple(ascii_indices),
        "is_simple_numeric": is_simple_numeric,
    }


def _scan_valid_frames(file_data, hdr):
    """Scan TOB3 frame headers/footers and return valid frames in chronological order.

    Uses ``struct.Struct.iter_unpack`` over a zero-copy ``memoryview`` so only
    frame metadata is touched during validation and ring-buffer ordering.

    Returns:
        list[tuple[int, int, int, int]]:
            Tuples are ``(base_recno, frame_start, sec, subsec)`` sorted by
            ``base_recno``.
    """
    frame_size = hdr["frame_size"]
    validation_stamp = hdr["validation_stamp"]
    data_start = hdr["header_byte_end"]
    total_frames = (len(file_data) - data_start) // frame_size
    if total_frames <= 0:
        return []

    data_end = data_start + total_frames * frame_size
    # Layout per frame: 12B LE header (<III), (frame_size - 14)B payload+flags, 2B LE vstamp (<H)
    frame_meta = struct.Struct(f"<III{frame_size - 14}xH")
    mv = memoryview(file_data)[data_start:data_end]

    valid_frames = []
    append_frame = valid_frames.append
    prev_recno = -1
    is_sorted = True
    fstart = data_start

    for sec, subsec, recno, vstamp in frame_meta.iter_unpack(mv):
        if vstamp == validation_stamp:
            if recno < prev_recno:
                is_sorted = False
            prev_recno = recno
            append_frame((recno, fstart, sec, subsec))
        fstart += frame_size

    if not is_sorted:
        valid_frames.sort(key=itemgetter(0))

    return valid_frames


def _clean_unpacked_values(raw_vals, schema):
    """Normalize a raw ``struct.unpack_from`` tuple to decoded Python values."""
    isfinite = math.isfinite
    vals = list(raw_vals)
    for i in schema["float_indices"]:
        if not isfinite(vals[i]):
            vals[i] = None
    for i in schema["int4_indices"]:
        if vals[i] == -2147483648:
            vals[i] = None
    for i in schema["int2_indices"]:
        if vals[i] == -32768:
            vals[i] = None
    for i in schema["ascii_indices"]:
        vals[i] = vals[i].split(b"\x00", 1)[0].decode("ascii", errors="replace")
    return vals


def _format_row_general(raw_vals, kinds):
    """Format a raw unpacked tuple to TOA5 CSV fields, handling NaN/Inf/sentinels/ASCII."""
    isfinite = math.isfinite
    parts = []
    append = parts.append
    for val, kind in zip(raw_vals, kinds):
        if kind == _KIND_FLOAT4:
            append("%.7G" % val if isfinite(val) else '"NAN"')
        elif kind == _KIND_FLOAT8:
            append("%.15G" % val if isfinite(val) else '"NAN"')
        elif kind == _KIND_INT4:
            append('"NAN"' if val == -2147483648 else str(val))
        elif kind == _KIND_INT2:
            append('"NAN"' if val == -32768 else str(val))
        elif kind == _KIND_ASCII:
            text = val.split(b"\x00", 1)[0].decode("ascii", errors="replace")
            append(f'"{text}"')
        else:
            append(str(val))
    return ",".join(parts)


def _extract_valid_records(file_data, hdr):
    """Extract valid TOB3 records from file bytes.

    Returns:
        list[tuple[int, int, int, list]]:
            Tuples are (seconds, subseconds, record_number, field_values).
    """
    valid_frames = _scan_valid_frames(file_data, hdr)
    if not valid_frames:
        return []

    record_size = hdr["record_size"]
    records_per_frame = hdr["records_per_frame"]
    schema = _compile_record_schema(hdr["field_types"])
    unpack_rec = schema["struct"].unpack_from
    ticks_per_sec = _TICKS_PER_SEC.get(hdr["time_resolution"], 10_000)
    interval_sec = _get_interval_seconds(hdr["lines"][1][1])

    records = []
    append_rec = records.append

    if records_per_frame == 1:
        for base_recno, fstart, sec, subsec in valid_frames:
            raw_vals = unpack_rec(file_data, fstart + 12)
            append_rec((sec, subsec, base_recno, _clean_unpacked_values(raw_vals, schema)))
    else:
        for base_recno, fstart, sec, subsec in valid_frames:
            base_ticks = sec * ticks_per_sec + subsec if interval_sec is not None else 0
            for rec_idx in range(records_per_frame):
                rec_offset = fstart + 12 + rec_idx * record_size
                if rec_idx == 0 or interval_sec is None:
                    rec_sec = sec
                    rec_subsec = subsec
                else:
                    total_ticks = base_ticks + round(rec_idx * interval_sec * ticks_per_sec)
                    rec_sec, rec_subsec = divmod(total_ticks, ticks_per_sec)
                raw_vals = unpack_rec(file_data, rec_offset)
                append_rec(
                    (rec_sec, rec_subsec, base_recno + rec_idx, _clean_unpacked_values(raw_vals, schema))
                )

    return records


def tob3_to_dataframe(input_path):
    """Parse a TOB3 binary file into a pandas DataFrame.

    Args:
        input_path: Path to the TOB3 .dat file.

    Returns:
        pandas.DataFrame with columns: TIMESTAMP, RECORD, and all TOB3 fields.
    """
    import pandas as pd

    with open(input_path, "rb") as f:
        file_data = f.read()

    hdr = parse_header(file_data)
    valid_frames = _scan_valid_frames(file_data, hdr)
    field_names = hdr["field_names"]

    if not valid_frames:
        return pd.DataFrame(columns=["TIMESTAMP", "RECORD"] + field_names)

    record_size = hdr["record_size"]
    records_per_frame = hdr["records_per_frame"]
    schema = _compile_record_schema(hdr["field_types"])
    unpack_rec = schema["struct"].unpack_from
    ticks_per_sec = _TICKS_PER_SEC.get(hdr["time_resolution"], 10_000)
    interval_sec = _get_interval_seconds(hdr["lines"][1][1])

    total_records = len(valid_frames) * records_per_frame
    timestamps = [None] * total_records
    recnos = [0] * total_records
    raw_rows = [None] * total_records

    epoch = CSI_EPOCH
    td = timedelta
    subsec_cache = {0: ""}
    last_sec = -1
    last_sec_str = ""

    if records_per_frame == 1:
        for idx, (recno, fstart, sec, subsec) in enumerate(valid_frames):
            if sec != last_sec:
                last_sec = sec
                last_sec_str = (epoch + td(seconds=sec)).isoformat(" ")
            if subsec:
                fstr = subsec_cache.get(subsec)
                if fstr is None:
                    fstr = _format_subsec(subsec, ticks_per_sec)
                    subsec_cache[subsec] = fstr
                timestamps[idx] = last_sec_str + fstr
            else:
                timestamps[idx] = last_sec_str
            recnos[idx] = recno
            raw_rows[idx] = unpack_rec(file_data, fstart + 12)
    else:
        idx = 0
        for base_recno, fstart, sec, subsec in valid_frames:
            base_ticks = sec * ticks_per_sec + subsec if interval_sec is not None else 0
            for rec_idx in range(records_per_frame):
                if rec_idx == 0 or interval_sec is None:
                    rec_sec = sec
                    rec_subsec = subsec
                else:
                    total_ticks = base_ticks + round(rec_idx * interval_sec * ticks_per_sec)
                    rec_sec, rec_subsec = divmod(total_ticks, ticks_per_sec)
                if rec_sec != last_sec:
                    last_sec = rec_sec
                    last_sec_str = (epoch + td(seconds=rec_sec)).isoformat(" ")
                if rec_subsec:
                    fstr = subsec_cache.get(rec_subsec)
                    if fstr is None:
                        fstr = _format_subsec(rec_subsec, ticks_per_sec)
                        subsec_cache[rec_subsec] = fstr
                    timestamps[idx] = last_sec_str + fstr
                else:
                    timestamps[idx] = last_sec_str
                recnos[idx] = base_recno + rec_idx
                raw_rows[idx] = unpack_rec(file_data, fstart + 12 + rec_idx * record_size)
                idx += 1

    # Transpose rows to columns in C via zip(*raw_rows) and clean per column.
    cols = list(zip(*raw_rows))
    isinf = math.isinf
    kinds = schema["kinds"]
    data_dict = {"TIMESTAMP": timestamps, "RECORD": recnos}

    for name, col, kind in zip(field_names, cols, kinds):
        if kind == _KIND_FLOAT4 or kind == _KIND_FLOAT8:
            # NaNs are already float('nan'); only replace +/-inf with NaN.
            if any(isinf(v) for v in col):
                nan = float("nan")
                col = [nan if isinf(v) else v for v in col]
        elif kind == _KIND_INT4:
            if -2147483648 in col:
                col = [None if v == -2147483648 else v for v in col]
        elif kind == _KIND_INT2:
            if -32768 in col:
                col = [None if v == -32768 else v for v in col]
        elif kind == _KIND_ASCII:
            col = [v.split(b"\x00", 1)[0].decode("ascii", errors="replace") for v in col]
        data_dict[name] = col

    return pd.DataFrame(data_dict)


def convert_tob3_to_toa5(input_path, output_path=None, verbose=True):
    """Convert a TOB3 binary file to TOA5 text format.

    Args:
        input_path: Path to the TOB3 .dat file
        output_path: Optional output path. Auto-generated if None.
        verbose: Print progress info

    Returns:
        Path to the output file
    """
    with open(input_path, "rb") as f:
        file_data = f.read()

    file_size = len(file_data)
    hdr = parse_header(file_data)

    frame_size = hdr["frame_size"]
    record_size = hdr["record_size"]
    records_per_frame = hdr["records_per_frame"]
    field_types = hdr["field_types"]
    field_names = hdr["field_names"]
    time_res = hdr["time_resolution"]
    data_start = hdr["header_byte_end"]
    total_frames = (file_size - data_start) // frame_size

    if verbose:
        print(f"  Table: {hdr['table_name']}")
        print(f"  Frame size: {frame_size}, Record size: {record_size}")
        print(f"  Records/frame: {records_per_frame}")
        print(f"  Total frames: {total_frames}")
        print(f"  Validation stamp: {hdr['validation_stamp']}")

    valid_frames = _scan_valid_frames(file_data, hdr)
    total_records = len(valid_frames) * records_per_frame

    if verbose:
        print(f"  Valid records: {total_records}")

    if not valid_frames:
        print("  WARNING: No valid records found!")
        return None

    # Generate output filename if not provided
    if output_path is None:
        _, _, first_sec, first_subsec = valid_frames[0]
        first_ts = _format_timestamp(first_sec, first_subsec, time_res)
        ts_for_name = first_ts.replace("-", "_").replace(":", "").replace(" ", "_")
        # Remove subseconds from filename
        if "." in ts_for_name:
            ts_for_name = ts_for_name[: ts_for_name.index(".")]
        # Format: TOA5_<station>_<table>_<record_count>_<timestamp>.dat
        base_dir = os.path.dirname(input_path)
        output_path = os.path.join(
            base_dir,
            f"TOA5_{hdr['station_name']}_{hdr['table_name']}"
            f"_{total_records}_{ts_for_name}.dat",
        )

    schema = _compile_record_schema(field_types)
    unpack_rec = schema["struct"].unpack_from
    data_fmt = schema["data_fmt"]
    kinds = schema["kinds"]
    is_simple_numeric = schema["is_simple_numeric"]
    ticks_per_sec = _TICKS_PER_SEC.get(time_res, 10_000)
    interval_sec = _get_interval_seconds(hdr["lines"][1][1])

    epoch = CSI_EPOCH
    td = timedelta
    subsec_cache = {0: ""}
    last_sec = -1
    last_sec_str = ""

    # Stream-write TOA5 output in large chunks with explicit CRLF line endings
    with open(output_path, "w", encoding="utf-8", newline="", buffering=1024 * 1024) as out:
        # Header line 0: environment info
        # Replace "TOB3" with "TOA5", replace creation_ts with table_name
        env_fields = [
            "TOA5",
            hdr["station_name"],
            hdr["logger_model"],
            hdr["serial_no"],
            hdr["os_version"],
            hdr["program_name"],
            hdr["program_sig"],
            hdr["table_name"],
        ]
        out.write(",".join(f'"{f}"' for f in env_fields) + "\r\n")

        # Header line 1: field names (prepend TIMESTAMP and RECORD)
        all_names = ["TIMESTAMP", "RECORD"] + field_names
        out.write(",".join(f'"{n}"' for n in all_names) + "\r\n")

        # Header line 2: units
        all_units = ["TS", "RN"] + hdr["field_units"]
        out.write(",".join(f'"{u}"' for u in all_units) + "\r\n")

        # Header line 3: processing types
        all_proc = ["", ""] + hdr["field_proc"]
        out.write(",".join(f'"{p}"' for p in all_proc) + "\r\n")

        buf = []
        buf_append = buf.append
        write = out.write
        chunk_size = 4096

        if records_per_frame == 1 and is_simple_numeric:
            # Hot path: 1 record/frame, numeric-only schema (e.g. high-rate time series)
            for recno, fstart, sec, subsec in valid_frames:
                if sec != last_sec:
                    last_sec = sec
                    last_sec_str = (epoch + td(seconds=sec)).isoformat(" ")
                if subsec:
                    fstr = subsec_cache.get(subsec)
                    if fstr is None:
                        fstr = _format_subsec(subsec, ticks_per_sec)
                        subsec_cache[subsec] = fstr
                    ts_str = last_sec_str + fstr
                else:
                    ts_str = last_sec_str

                raw_vals = unpack_rec(file_data, fstart + 12)
                dstr = data_fmt % raw_vals
                if "N" in dstr:
                    dstr = _format_row_general(raw_vals, kinds)
                buf_append(f'"{ts_str}",{recno},{dstr}\r\n')
                if len(buf) >= chunk_size:
                    write("".join(buf))
                    buf.clear()
        elif records_per_frame == 1:
            # 1 record/frame with mixed types (ASCII, INT4/INT2 sentinels, floats)
            for recno, fstart, sec, subsec in valid_frames:
                if sec != last_sec:
                    last_sec = sec
                    last_sec_str = (epoch + td(seconds=sec)).isoformat(" ")
                if subsec:
                    fstr = subsec_cache.get(subsec)
                    if fstr is None:
                        fstr = _format_subsec(subsec, ticks_per_sec)
                        subsec_cache[subsec] = fstr
                    ts_str = last_sec_str + fstr
                else:
                    ts_str = last_sec_str

                raw_vals = unpack_rec(file_data, fstart + 12)
                dstr = _format_row_general(raw_vals, kinds)
                buf_append(f'"{ts_str}",{recno},{dstr}\r\n')
                if len(buf) >= chunk_size:
                    write("".join(buf))
                    buf.clear()
        else:
            # Multi-record frames
            for base_recno, fstart, sec, subsec in valid_frames:
                base_ticks = sec * ticks_per_sec + subsec if interval_sec is not None else 0
                for rec_idx in range(records_per_frame):
                    if rec_idx == 0 or interval_sec is None:
                        rec_sec = sec
                        rec_subsec = subsec
                    else:
                        total_ticks = base_ticks + round(rec_idx * interval_sec * ticks_per_sec)
                        rec_sec, rec_subsec = divmod(total_ticks, ticks_per_sec)
                    if rec_sec != last_sec:
                        last_sec = rec_sec
                        last_sec_str = (epoch + td(seconds=rec_sec)).isoformat(" ")
                    if rec_subsec:
                        fstr = subsec_cache.get(rec_subsec)
                        if fstr is None:
                            fstr = _format_subsec(rec_subsec, ticks_per_sec)
                            subsec_cache[rec_subsec] = fstr
                        ts_str = last_sec_str + fstr
                    else:
                        ts_str = last_sec_str

                    raw_vals = unpack_rec(file_data, fstart + 12 + rec_idx * record_size)
                    if is_simple_numeric:
                        dstr = data_fmt % raw_vals
                        if "N" in dstr:
                            dstr = _format_row_general(raw_vals, kinds)
                    else:
                        dstr = _format_row_general(raw_vals, kinds)
                    buf_append(f'"{ts_str}",{base_recno + rec_idx},{dstr}\r\n')
                    if len(buf) >= chunk_size:
                        write("".join(buf))
                        buf.clear()

        if buf:
            write("".join(buf))

    if verbose:
        print(f"  Output: {output_path}")

    return output_path


def find_tob3_files(path):
    """Find all TOB3 .dat files in a directory (excluding TOA5 files)."""
    if os.path.isfile(path):
        return [path]

    dat_files = glob.glob(os.path.join(path, "*.dat"))
    tob3_files = []
    for f in dat_files:
        basename = os.path.basename(f)
        if basename.upper().startswith("TOA5"):
            continue
        # Quick check: read first few bytes to confirm TOB3
        try:
            with open(f, "rb") as fh:
                magic = fh.read(6)
            if magic == b'"TOB3"':
                tob3_files.append(f)
        except (IOError, OSError):
            pass

    return sorted(tob3_files)


def parse_toa5_header(file_path):
    """Parse the header of a TOA5 file to extract metadata.

    Returns:
        dict with keys: station_name, logger_model, serial_no, os_version,
        program_name, program_sig, table_name, field_names, field_units,
        field_proc
    """
    with open(file_path, "r") as f:
        lines = [next(f).strip() for _ in range(4)]

    # Line 0: environment info
    env_fields = next(csv.reader(io.StringIO(lines[0])))
    if env_fields[0] != "TOA5":
        raise ValueError(f"Expected TOA5 file, got '{env_fields[0]}'")

    return {
        "station_name": env_fields[1],
        "logger_model": env_fields[2],
        "serial_no": env_fields[3],
        "os_version": env_fields[4],
        "program_name": env_fields[5],
        "program_sig": env_fields[6],
        "table_name": env_fields[7],
        "field_names": next(csv.reader(io.StringIO(lines[1])))[
            2:
        ],  # skip TIMESTAMP, RECORD
        "field_units": next(csv.reader(io.StringIO(lines[2])))[2:],
        "field_proc": next(csv.reader(io.StringIO(lines[3])))[2:],
    }


def toa5_to_pandas(file_path):
    """Load a TOA5 file into a pandas DataFrame."""
    import pandas as pd

    header = parse_toa5_header(file_path)
    df = pd.read_csv(
        file_path,
        skiprows=4,
        names=["TIMESTAMP"] + ["RECORD"] + header["field_names"],
        parse_dates=True,
    )
    df["TIMESTAMP"] = pd.to_datetime(df["TIMESTAMP"], errors="coerce")
    return df, header


def _read_header_from_file(file_path):
    """Read and parse only the 6-line TOB3 header without loading the whole file."""
    with open(file_path, "rb") as fh:
        buf = fh.read(8192)
        while buf.count(b"\r\n") < 6:
            more = fh.read(8192)
            if not more:
                break
            buf += more
    return parse_header(buf)


def _resolve_output_format(output_path, output_format, *, allow_toa5=True):
    """Normalize or infer an output format string from output_path/output_format."""
    valid_formats = (
        ("toa5", "parquet", "ipc", "duckdb", "sqlite", "csv", "ndjson")
        if allow_toa5
        else ("parquet", "ipc", "duckdb", "sqlite", "csv", "ndjson")
    )

    if output_format is None:
        if output_path is None:
            return "toa5" if allow_toa5 else None
        ext = os.path.splitext(str(output_path))[1].lower()
        fmt = _EXT_TO_FORMAT.get(ext)
        if fmt is None or (not allow_toa5 and fmt == "toa5"):
            raise ValueError(
                f"Cannot infer output format from extension {ext!r}. "
                f"Set output_format to one of: {', '.join(valid_formats)}."
            )
        return fmt

    fmt = _FORMAT_ALIASES.get(output_format.lower())
    if fmt is None or (not allow_toa5 and fmt == "toa5"):
        raise ValueError(
            f"Unknown output_format {output_format!r}; use one of: {', '.join(valid_formats)}"
        )
    return fmt


def _import_polars():
    try:
        import polars as pl
    except ImportError as exc:
        raise ImportError(
            "polars is required for Polars/Parquet/IPC output. Install it with: pip install polars"
        ) from exc
    return pl


def _import_duckdb():
    try:
        import duckdb
    except ImportError as exc:
        raise ImportError(
            "duckdb is required for DuckDB output. Install it with: pip install duckdb"
        ) from exc
    return duckdb


def _write_polars_sqlite(df, output_path, table_name, if_exists="replace"):
    """Write a Polars DataFrame to a SQLite database using stdlib sqlite3."""
    import sqlite3

    pl = _import_polars()

    # Format Datetime columns to ISO-8601 strings for clean SQLite storage
    exprs = []
    for col_name, dtype in zip(df.columns, df.dtypes):
        if dtype == pl.Datetime or isinstance(dtype, pl.Datetime):
            exprs.append(pl.col(col_name).dt.to_string("%Y-%m-%d %H:%M:%S%.f"))
        else:
            exprs.append(pl.col(col_name))
    out_df = df.select(exprs) if exprs else df

    col_defs = []
    for col_name, dtype in zip(out_df.columns, out_df.dtypes):
        if dtype.is_integer():
            sql_type = "INTEGER"
        elif dtype.is_float():
            sql_type = "REAL"
        else:
            sql_type = "TEXT"
        escaped_col = col_name.replace('"', '""')
        col_defs.append(f'"{escaped_col}" {sql_type}')

    escaped_tbl = table_name.replace('"', '""')
    placeholders = ",".join(["?"] * len(out_df.columns))

    conn = sqlite3.connect(output_path)
    try:
        cur = conn.cursor()
        if if_exists == "replace":
            cur.execute(f'DROP TABLE IF EXISTS "{escaped_tbl}"')
        cur.execute(f'CREATE TABLE IF NOT EXISTS "{escaped_tbl}" ({", ".join(col_defs)})')
        cur.executemany(
            f'INSERT INTO "{escaped_tbl}" VALUES ({placeholders})',
            out_df.iter_rows(),
        )
        conn.commit()
    finally:
        conn.close()


def _write_polars_output(
    df,
    output_path,
    output_format,
    *,
    table_name="data",
    compression="zstd",
    if_exists="replace",
):
    """Write a Polars DataFrame to Parquet, Arrow IPC/Feather, DuckDB, SQLite, CSV, or NDJSON."""
    output_path = str(output_path)

    if output_format == "parquet":
        df.write_parquet(output_path, compression=compression)
    elif output_format == "ipc":
        ipc_comp = compression if compression in ("uncompressed", "lz4", "zstd") else "zstd"
        df.write_ipc(output_path, compression=ipc_comp)
    elif output_format == "csv":
        df.write_csv(output_path)
    elif output_format == "ndjson":
        df.write_ndjson(output_path)
    elif output_format == "sqlite":
        _write_polars_sqlite(df, output_path, table_name, if_exists=if_exists)
    elif output_format == "duckdb":
        duckdb = _import_duckdb()
        escaped_tbl = table_name.replace('"', '""')
        conn = duckdb.connect(output_path)
        try:
            if if_exists == "append":
                conn.execute(
                    f'CREATE TABLE IF NOT EXISTS "{escaped_tbl}" AS SELECT * FROM df LIMIT 0'
                )
                conn.execute(f'INSERT INTO "{escaped_tbl}" SELECT * FROM df')
            else:
                conn.execute(f'CREATE OR REPLACE TABLE "{escaped_tbl}" AS SELECT * FROM df')
        finally:
            conn.close()
    else:
        raise ValueError(f"Unsupported output_format: {output_format!r}")

    return output_path


def tob3_to_polars(input_path, *, parse_timestamps=True, nan_to_null=True):
    """Parse a TOB3 binary file directly into a Polars DataFrame.

    Args:
        input_path: Path to the TOB3 .dat file.
        parse_timestamps: If True (default), ``TIMESTAMP`` has dtype
            ``pl.Datetime("us")``; if False, formatted TOA5 strings.
        nan_to_null: If True (default), convert IEEE NaN/Inf sentinels to
            Polars ``null`` values for clean Parquet/DuckDB/SQL aggregations.

    Returns:
        polars.DataFrame with columns: TIMESTAMP, RECORD, and all TOB3 fields.
    """
    pl = _import_polars()

    with open(input_path, "rb") as f:
        file_data = f.read()

    hdr = parse_header(file_data)
    valid_frames = _scan_valid_frames(file_data, hdr)
    field_names = hdr["field_names"]
    schema = _compile_record_schema(hdr["field_types"])
    kinds = schema["kinds"]

    def _polars_dtype(kind):
        if kind == _KIND_FLOAT4:
            return pl.Float32
        if kind == _KIND_FLOAT8:
            return pl.Float64
        if kind == _KIND_ASCII:
            return pl.String
        return pl.Int64

    if not valid_frames:
        ts_dtype = pl.Datetime("us") if parse_timestamps else pl.String
        empty_schema = {"TIMESTAMP": ts_dtype, "RECORD": pl.Int64}
        for name, kind in zip(field_names, kinds):
            empty_schema[name] = _polars_dtype(kind)
        return pl.DataFrame(schema=empty_schema)

    record_size = hdr["record_size"]
    records_per_frame = hdr["records_per_frame"]
    unpack_rec = schema["struct"].unpack_from
    time_res = hdr["time_resolution"]
    ticks_per_sec = _TICKS_PER_SEC.get(time_res, 10_000)
    us_per_tick = _US_PER_TICK.get(time_res, 100)
    interval_sec = _get_interval_seconds(hdr["lines"][1][1])

    total_records = len(valid_frames) * records_per_frame
    recnos = [0] * total_records
    raw_rows = [None] * total_records

    if parse_timestamps:
        ts_us = [0] * total_records
        epoch_unix_us = _CSI_EPOCH_UNIX_US
        if records_per_frame == 1:
            for idx, (recno, fstart, sec, subsec) in enumerate(valid_frames):
                ts_us[idx] = sec * 1_000_000 + subsec * us_per_tick + epoch_unix_us
                recnos[idx] = recno
                raw_rows[idx] = unpack_rec(file_data, fstart + 12)
        else:
            idx = 0
            for base_recno, fstart, sec, subsec in valid_frames:
                base_ticks = sec * ticks_per_sec + subsec if interval_sec is not None else 0
                for rec_idx in range(records_per_frame):
                    if rec_idx == 0 or interval_sec is None:
                        rec_sec, rec_subsec = sec, subsec
                    else:
                        total_ticks = base_ticks + round(rec_idx * interval_sec * ticks_per_sec)
                        rec_sec, rec_subsec = divmod(total_ticks, ticks_per_sec)
                    ts_us[idx] = rec_sec * 1_000_000 + rec_subsec * us_per_tick + epoch_unix_us
                    recnos[idx] = base_recno + rec_idx
                    raw_rows[idx] = unpack_rec(file_data, fstart + 12 + rec_idx * record_size)
                    idx += 1
        ts_series = pl.Series("TIMESTAMP", ts_us, dtype=pl.Int64).cast(pl.Datetime("us"))
    else:
        timestamps = [None] * total_records
        epoch = CSI_EPOCH
        td = timedelta
        subsec_cache = {0: ""}
        last_sec = -1
        last_sec_str = ""
        if records_per_frame == 1:
            for idx, (recno, fstart, sec, subsec) in enumerate(valid_frames):
                if sec != last_sec:
                    last_sec = sec
                    last_sec_str = (epoch + td(seconds=sec)).isoformat(" ")
                if subsec:
                    fstr = subsec_cache.get(subsec)
                    if fstr is None:
                        fstr = _format_subsec(subsec, ticks_per_sec)
                        subsec_cache[subsec] = fstr
                    timestamps[idx] = last_sec_str + fstr
                else:
                    timestamps[idx] = last_sec_str
                recnos[idx] = recno
                raw_rows[idx] = unpack_rec(file_data, fstart + 12)
        else:
            idx = 0
            for base_recno, fstart, sec, subsec in valid_frames:
                base_ticks = sec * ticks_per_sec + subsec if interval_sec is not None else 0
                for rec_idx in range(records_per_frame):
                    if rec_idx == 0 or interval_sec is None:
                        rec_sec, rec_subsec = sec, subsec
                    else:
                        total_ticks = base_ticks + round(rec_idx * interval_sec * ticks_per_sec)
                        rec_sec, rec_subsec = divmod(total_ticks, ticks_per_sec)
                    if rec_sec != last_sec:
                        last_sec = rec_sec
                        last_sec_str = (epoch + td(seconds=rec_sec)).isoformat(" ")
                    if rec_subsec:
                        fstr = subsec_cache.get(rec_subsec)
                        if fstr is None:
                            fstr = _format_subsec(rec_subsec, ticks_per_sec)
                            subsec_cache[rec_subsec] = fstr
                        timestamps[idx] = last_sec_str + fstr
                    else:
                        timestamps[idx] = last_sec_str
                    recnos[idx] = base_recno + rec_idx
                    raw_rows[idx] = unpack_rec(file_data, fstart + 12 + rec_idx * record_size)
                    idx += 1
        ts_series = pl.Series("TIMESTAMP", timestamps, dtype=pl.String)

    cols = list(zip(*raw_rows))
    isinf = math.isinf
    series_list = [ts_series, pl.Series("RECORD", recnos, dtype=pl.Int64)]

    for name, col, kind in zip(field_names, cols, kinds):
        if kind == _KIND_FLOAT4 or kind == _KIND_FLOAT8:
            dtype = pl.Float32 if kind == _KIND_FLOAT4 else pl.Float64
            if any(isinf(v) for v in col):
                col = [None if isinf(v) else v for v in col]
            s = pl.Series(name, col, dtype=dtype)
            if nan_to_null:
                s = s.fill_nan(None)
            series_list.append(s)
        elif kind == _KIND_INT4:
            if -2147483648 in col:
                col = [None if v == -2147483648 else v for v in col]
            series_list.append(pl.Series(name, col, dtype=pl.Int64))
        elif kind == _KIND_INT2:
            if -32768 in col:
                col = [None if v == -32768 else v for v in col]
            series_list.append(pl.Series(name, col, dtype=pl.Int64))
        elif kind == _KIND_ASCII:
            col = [v.split(b"\x00", 1)[0].decode("ascii", errors="replace") for v in col]
            series_list.append(pl.Series(name, col, dtype=pl.String))
        else:
            series_list.append(pl.Series(name, col, dtype=pl.Int64))

    return pl.DataFrame(series_list)


def convert_tob3(
    input_path,
    output_path=None,
    output_format=None,
    *,
    table_name=None,
    compression="zstd",
    parse_timestamps=True,
    verbose=True,
):
    """Convert a single TOB3 file to TOA5, Parquet, Arrow IPC/Feather, DuckDB, SQLite, CSV, or NDJSON.

    Args:
        input_path: Path to the TOB3 .dat file.
        output_path: Destination file path. If None, auto-generated from input_path and output_format.
        output_format: Target format (``"toa5"``, ``"parquet"``, ``"ipc"``/``"feather"``/``"arrow"``,
            ``"duckdb"``, ``"sqlite"``, ``"csv"``, ``"ndjson"``/``"jsonl"``). Inferred from
            ``output_path`` extension when None (defaults to ``"toa5"`` if both are None).
        table_name: Table name for DuckDB/SQLite outputs (defaults to TOB3 table name).
        compression: Compression codec for Parquet/IPC (default ``"zstd"``).
        parse_timestamps: Store native ``Datetime("us")`` timestamps in binary formats (default True).
        verbose: Print progress info.

    Returns:
        Path to the output file (str), or None if no valid records were found for TOA5.
    """
    fmt = _resolve_output_format(output_path, output_format, allow_toa5=True)
    if fmt == "toa5":
        return convert_tob3_to_toa5(input_path, output_path=output_path, verbose=verbose)

    if output_path is None:
        stem = os.path.splitext(str(input_path))[0]
        output_path = stem + _FORMAT_DEFAULT_EXT[fmt]

    df = tob3_to_polars(input_path, parse_timestamps=parse_timestamps)
    tbl = table_name
    if tbl is None and fmt in ("duckdb", "sqlite"):
        tbl = _read_header_from_file(input_path)["table_name"] or "data"

    out = _write_polars_output(
        df,
        output_path,
        fmt,
        table_name=tbl or "data",
        compression=compression,
    )
    if verbose:
        print(f"  Output ({fmt}, {len(df)} records): {out}")
    return out


def tob3_to_duckdb(
    input_path,
    db_path=":memory:",
    table_name=None,
    *,
    if_exists="replace",
    deduplicate=True,
    parse_timestamps=True,
    verbose=True,
):
    """Load one or more TOB3 files directly into a DuckDB database via Polars (zero-copy Arrow).

    Args:
        input_path: Single TOB3 file path, directory of TOB3 files, or list/tuple of paths.
        db_path: Path to a ``.duckdb`` file, or ``":memory:"`` for an in-memory database.
        table_name: Target DuckDB table name (defaults to the TOB3 table name from the first file).
        if_exists: ``"replace"`` (default) or ``"append"``.
        deduplicate: Remove duplicate ``RECORD`` values when loading multiple files (default True).
        parse_timestamps: Store native ``TIMESTAMP`` values (default True).
        verbose: Print progress info.

    Returns:
        Open ``duckdb.DuckDBPyConnection`` when ``db_path == ":memory:"``, otherwise ``str(db_path)``.
    """
    pl = _import_polars()
    duckdb = _import_duckdb()

    if isinstance(input_path, (list, tuple)):
        files = list(input_path)
    else:
        files = find_tob3_files(input_path)

    if not files:
        raise ValueError(f"No TOB3 files found in {input_path!r}")

    frames = []
    detected_table = None
    reference_columns = None
    for i, fpath in enumerate(files):
        if verbose:
            print(f"  Reading [{i+1}/{len(files)}]: {os.path.basename(fpath)}")
        df = tob3_to_polars(fpath, parse_timestamps=parse_timestamps)
        if reference_columns is None:
            reference_columns = df.columns
            detected_table = _read_header_from_file(fpath)["table_name"]
        elif df.columns != reference_columns:
            raise ValueError(
                f"Schema mismatch: {fpath!r} has columns {df.columns} "
                f"but expected {reference_columns}"
            )
        frames.append(df)

    combined = frames[0] if len(frames) == 1 else pl.concat(frames, how="vertical")
    if deduplicate and len(frames) > 1:
        combined = combined.unique(subset=["RECORD"], keep="last", maintain_order=True)
    combined = combined.sort("TIMESTAMP")

    tbl = (table_name or detected_table or "data").replace('"', '""')
    conn = duckdb.connect(str(db_path))
    if if_exists == "append":
        conn.execute(f'CREATE TABLE IF NOT EXISTS "{tbl}" AS SELECT * FROM combined LIMIT 0')
        conn.execute(f'INSERT INTO "{tbl}" SELECT * FROM combined')
    else:
        conn.execute(f'CREATE OR REPLACE TABLE "{tbl}" AS SELECT * FROM combined')

    if str(db_path) == ":memory:":
        return conn

    conn.close()
    if verbose:
        print(f"  Output (duckdb, table={tbl}, {len(combined)} records): {db_path}")
    return str(db_path)


def combine_tob3_files(
    input_path,
    output_path,
    output_format=None,
    table_name=None,
    deduplicate=True,
    verbose=True,
    *,
    compression="zstd",
    parse_timestamps=True,
):
    """Combine multiple TOB3 files into a single Parquet, Arrow IPC/Feather, DuckDB, SQLite, CSV, or NDJSON file.

    Uses Polars internally for fast columnar concatenation, deduplication, sorting, and export.

    Args:
        input_path: Directory containing TOB3 .dat files, or a list of file paths.
        output_path: Destination file path. Extension is used to infer format when
            output_format is None: ``.parquet``/``.pq`` → parquet, ``.ipc``/``.feather``/``.arrow`` → ipc,
            ``.duckdb`` → duckdb, ``.sqlite``/``.sqlite3``/``.db`` → sqlite, ``.csv`` → csv,
            ``.ndjson``/``.jsonl`` → ndjson.
        output_format: Explicit format override: ``"parquet"``, ``"ipc"`` (or ``"feather"``/``"arrow"``),
            ``"duckdb"``, ``"sqlite"``, ``"csv"``, or ``"ndjson"`` (or ``"jsonl"``).
        table_name: Table name for sqlite/duckdb outputs. Defaults to the TOB3 table name
            from the first file; falls back to ``"data"``.
        deduplicate: Remove rows with duplicate RECORD numbers (keeps last seen). Default True.
        verbose: Print progress info. Default True.
        compression: Compression codec for Parquet/IPC outputs (default ``"zstd"``).
        parse_timestamps: Store native ``Datetime("us")`` timestamps (default True).

    Returns:
        Path to the output file (str).

    Raises:
        ValueError: If no TOB3 files are found, the format cannot be determined, or files
            have incompatible schemas.
        ImportError: If duckdb is not installed when output_format="duckdb".
    """
    pl = _import_polars()

    # Collect files
    if isinstance(input_path, (list, tuple)):
        files = list(input_path)
    else:
        files = find_tob3_files(input_path)

    if not files:
        raise ValueError(f"No TOB3 files found in {input_path!r}")

    # Determine output format
    output_format = _resolve_output_format(output_path, output_format, allow_toa5=False)

    if output_format == "duckdb":
        _import_duckdb()

    # Read and combine all files via Polars
    frames = []
    detected_table = None
    reference_columns = None

    for i, fpath in enumerate(files):
        if verbose:
            print(f"  Reading [{i+1}/{len(files)}]: {os.path.basename(fpath)}")
        try:
            df = tob3_to_polars(fpath, parse_timestamps=parse_timestamps)
        except Exception as exc:
            if verbose:
                print(f"    WARNING: skipping {fpath!r} — {exc}")
            continue

        if reference_columns is None:
            reference_columns = df.columns
            detected_table = _read_header_from_file(fpath)["table_name"]
        elif df.columns != reference_columns:
            raise ValueError(
                f"Schema mismatch: {fpath!r} has columns {df.columns} "
                f"but expected {reference_columns}"
            )

        frames.append(df)

    if not frames:
        raise ValueError("No valid records could be read from any TOB3 file.")

    combined = frames[0] if len(frames) == 1 else pl.concat(frames, how="vertical")

    if deduplicate:
        combined = combined.unique(subset=["RECORD"], keep="last", maintain_order=True)

    combined = combined.sort("TIMESTAMP")

    if verbose:
        print(f"  Total records after combining: {len(combined)}")

    tbl = table_name or detected_table or "data"
    output_path = _write_polars_output(
        combined,
        output_path,
        output_format,
        table_name=tbl,
        compression=compression,
    )

    if verbose:
        print(f"  Output ({output_format}): {output_path}")

    return output_path


def main():
    import argparse

    parser = argparse.ArgumentParser(
        description="Convert Campbell Scientific TOB3 binary files to TOA5, Parquet, Arrow IPC, DuckDB, SQLite, CSV, or NDJSON.",
    )
    parser.add_argument(
        "inputs",
        nargs="+",
        help="Input TOB3 file(s), directory, or glob pattern (optionally followed by an explicit output path for single-file conversion).",
    )
    parser.add_argument(
        "-f",
        "--format",
        dest="output_format",
        default=None,
        help="Output format: toa5, parquet, ipc/feather/arrow, duckdb, sqlite, csv, ndjson.",
    )
    parser.add_argument(
        "-o",
        "--output",
        dest="output_path",
        default=None,
        help="Explicit output file path.",
    )
    parser.add_argument(
        "--combine",
        action="store_true",
        help="Combine all matched TOB3 files into a single output file (requires -o/--output).",
    )
    parser.add_argument(
        "--compression",
        default="zstd",
        help="Compression codec for Parquet/IPC (default: zstd).",
    )
    parser.add_argument(
        "--table",
        dest="table_name",
        default=None,
        help="Table name for DuckDB/SQLite outputs.",
    )

    parsed = parser.parse_args()
    args = parsed.inputs
    output_path = parsed.output_path
    output_format = parsed.output_format

    # Collect all input files (preserving legacy 2-positional-arg `input output` syntax)
    input_files = []
    if (
        output_path is None
        and not parsed.combine
        and len(args) == 2
        and not glob.has_magic(args[1])
        and not os.path.isdir(args[1])
        and not os.path.isfile(args[1])
    ):
        input_files = find_tob3_files(args[0])
        output_path = args[1]
    else:
        for arg in args:
            if glob.has_magic(arg):
                for match in glob.glob(arg):
                    input_files.extend(find_tob3_files(match))
            else:
                input_files.extend(find_tob3_files(arg))

    if not input_files:
        print("No TOB3 files found.")
        sys.exit(1)

    if parsed.combine:
        if not output_path:
            parser.error("--combine requires -o/--output to specify the destination file.")
        result = combine_tob3_files(
            input_files,
            output_path,
            output_format=output_format,
            table_name=parsed.table_name,
            compression=parsed.compression,
        )
        print(f"  Done: {result}")
        return

    for i, input_file in enumerate(input_files):
        print(f"\nConverting [{i+1}/{len(input_files)}]: {input_file}")
        out = output_path if len(input_files) == 1 else None
        result = convert_tob3(
            input_file,
            output_path=out,
            output_format=output_format,
            table_name=parsed.table_name,
            compression=parsed.compression,
        )
        if result:
            print(f"  Done: {result}")


if __name__ == "__main__":
    main()

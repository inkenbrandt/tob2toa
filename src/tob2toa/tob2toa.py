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

# Sub-second ticks per second by TOB3 time resolution string
_TICKS_PER_SEC = {
    "Sec100Usec": 10_000,
    "SecMsec": 1_000,
    "SecUsec": 1_000_000,
    "Sec10Usec": 100_000,
    "Sec10Msec": 100,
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


def combine_tob3_files(input_path, output_path, output_format=None, table_name=None, deduplicate=True, verbose=True):
    """Combine multiple TOB3 files from a directory into a single SQLite, DuckDB, or Parquet file.

    Args:
        input_path: Directory containing TOB3 .dat files, or a list of file paths.
        output_path: Destination file path. Extension is used to infer format when
            output_format is None: .sqlite/.sqlite3/.db → sqlite, .duckdb → duckdb,
            .parquet/.pq → parquet.
        output_format: Explicit format override: "sqlite", "duckdb", or "parquet".
        table_name: Table name for sqlite/duckdb outputs. Defaults to the TOB3 table name
            from the first file; falls back to "data" if files have mixed table names.
        deduplicate: Remove rows with duplicate RECORD numbers (keeps last seen). Default True.
        verbose: Print progress info. Default True.

    Returns:
        Path to the output file (str).

    Raises:
        ValueError: If no TOB3 files are found, the format cannot be determined, or files
            have incompatible schemas.
        ImportError: If duckdb is not installed when output_format="duckdb".
    """
    import pandas as pd

    # Collect files
    if isinstance(input_path, (list, tuple)):
        files = list(input_path)
    else:
        files = find_tob3_files(input_path)

    if not files:
        raise ValueError(f"No TOB3 files found in {input_path!r}")

    # Determine output format
    if output_format is None:
        ext = os.path.splitext(output_path)[1].lower()
        if ext in (".sqlite", ".sqlite3", ".db"):
            output_format = "sqlite"
        elif ext == ".duckdb":
            output_format = "duckdb"
        elif ext in (".parquet", ".pq"):
            output_format = "parquet"
        else:
            raise ValueError(
                f"Cannot infer output format from extension {ext!r}. "
                "Set output_format to 'sqlite', 'duckdb', or 'parquet'."
            )

    output_format = output_format.lower()
    if output_format not in ("sqlite", "duckdb", "parquet"):
        raise ValueError(f"Unknown output_format {output_format!r}; use 'sqlite', 'duckdb', or 'parquet'")

    if output_format == "duckdb":
        try:
            import duckdb
        except ImportError as exc:
            raise ImportError(
                "duckdb is required for DuckDB output. Install it with: pip install duckdb"
            ) from exc

    # Read and combine all files
    frames = []
    detected_table = None
    reference_columns = None

    for i, fpath in enumerate(files):
        if verbose:
            print(f"  Reading [{i+1}/{len(files)}]: {os.path.basename(fpath)}")
        try:
            df = tob3_to_dataframe(fpath)
        except Exception as exc:
            if verbose:
                print(f"    WARNING: skipping {fpath!r} — {exc}")
            continue

        if reference_columns is None:
            reference_columns = list(df.columns)
            # Detect table name from header without re-reading the entire file
            with open(fpath, "rb") as fh:
                buf = fh.read(8192)
                while buf.count(b"\r\n") < 6:
                    more = fh.read(8192)
                    if not more:
                        break
                    buf += more
            hdr = parse_header(buf)
            detected_table = hdr["table_name"]
        elif list(df.columns) != reference_columns:
            raise ValueError(
                f"Schema mismatch: {fpath!r} has columns {list(df.columns)} "
                f"but expected {reference_columns}"
            )

        frames.append(df)

    if not frames:
        raise ValueError("No valid records could be read from any TOB3 file.")

    combined = pd.concat(frames, ignore_index=True)

    if deduplicate:
        combined = combined.drop_duplicates(subset=["RECORD"], keep="last")

    combined = combined.sort_values("TIMESTAMP").reset_index(drop=True)

    if verbose:
        print(f"  Total records after combining: {len(combined)}")

    # Resolve table name
    tbl = table_name or detected_table or "data"

    # Write output
    output_path = str(output_path)

    if output_format == "sqlite":
        import sqlite3
        conn = sqlite3.connect(output_path)
        try:
            combined.to_sql(tbl, conn, if_exists="replace", index=False)
            conn.commit()
        finally:
            conn.close()

    elif output_format == "duckdb":
        conn = duckdb.connect(output_path)
        try:
            conn.execute(f'CREATE OR REPLACE TABLE "{tbl}" AS SELECT * FROM combined')
        finally:
            conn.close()

    elif output_format == "parquet":
        combined.to_parquet(output_path, index=False)

    if verbose:
        print(f"  Output ({output_format}): {output_path}")

    return output_path


def main():
    if len(sys.argv) < 2:
        print("Usage: python tob3_to_toa5.py <input.dat> [output.dat]")
        print("       python tob3_to_toa5.py <directory>")
        print("       python tob3_to_toa5.py *.dat")
        sys.exit(1)

    args = sys.argv[1:]

    # Collect all input files
    input_files = []
    output_path = None

    if len(args) == 2 and not glob.has_magic(args[1]) and not os.path.isdir(args[1]):
        # Single file with explicit output
        input_files = find_tob3_files(args[0])
        output_path = args[1]
    else:
        for arg in args:
            if glob.has_magic(arg):
                for match in glob.glob(arg):
                    input_files.extend(find_tob3_files(match))
            elif os.path.isdir(arg):
                input_files.extend(find_tob3_files(arg))
            else:
                input_files.extend(find_tob3_files(arg))

    if not input_files:
        print("No TOB3 files found.")
        sys.exit(1)

    for i, input_file in enumerate(input_files):
        print(f"\nConverting [{i+1}/{len(input_files)}]: {input_file}")
        out = output_path if len(input_files) == 1 else None
        result = convert_tob3_to_toa5(input_file, out)
        if result:
            print(f"  Done: {result}")


if __name__ == "__main__":
    main()

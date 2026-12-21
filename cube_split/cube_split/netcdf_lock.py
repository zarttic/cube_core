"""Process-wide serialization for NetCDF4/HDF5 C library access.

The netCDF4 Python bindings and GDAL's HDF5 support share non-thread-safe
HDF5 C library state. Every thread that opens, reads or closes NetCDF/HDF5
containers through those libraries must hold the same re-entrant lock so
concurrent partition and quality tasks cannot corrupt the library or crash
the process.
"""

from __future__ import annotations

import threading

NETCDF_READ_LOCK = threading.RLock()

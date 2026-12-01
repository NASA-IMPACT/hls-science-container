"""Collection 2 output encoding constants used by LaSRC.

Constants follow ``output.h`` in espa-surface-reflectance v3.5.1.0.
"""

import numpy as np

SCALE_FACTOR_REFL = 0.0000275
OFFSET_REFL = -0.2
SCALE_FACTOR_TH = 0.00341802
OFFSET_TH = 149.0
SCALE_FACTOR_AERO = 0.001
FILL_VALUE = 0
FILL_VALUE_AERO = -9999

MIN_VALID_REFL = -0.2
MAX_VALID_REFL = 1.6
MIN_VALID_TH = 150.0
MAX_VALID_TH = 350.0
MIN_VALID_AERO = 0.0
MAX_VALID_AERO = 5.0


def decode_reflectance(dn: np.ndarray) -> np.ndarray:
    """Decode uint16 reflectance DN to float32, with NaN at fill."""
    dn = np.asarray(dn)
    refl = (dn.astype(np.float64) * SCALE_FACTOR_REFL + OFFSET_REFL).astype(np.float32)
    refl[dn == FILL_VALUE] = np.nan
    return refl

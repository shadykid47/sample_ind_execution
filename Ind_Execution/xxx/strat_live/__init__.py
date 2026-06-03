"""
Module: __init__.py (for the strat_live package)

Entry point for the `strat_live` package. Imports strategy classes that are
in use (present in active weight files) and exposes them via strats_dict.
"""
from .evrl_btst import EVRLBTST
from .evrl_ind import EVRLIND
from .evrs_dir2 import EVRSDIR2
from .evrs_nondir2 import EVRSNONDIR2
from .mover_tbs import MOVERTBS
from .ntheta5 import NTHETA5
from .sm import SM
from .sr import SR
from .vk1 import VK1
from .vk2 import VK2
from .vk_dir import VKDIR
from .pos_atbsdir2 import POSATBSDIR2
from .pos_atbsnondir import POSATBSNONDIR
from .pos_psar import PSAR
from .vk3 import VK3

strats_dict = {
    'psar' : PSAR,
    'posatbsdir2': POSATBSDIR2,
    'posatbsnondir': POSATBSNONDIR,
    'evrlbtst': EVRLBTST,
    'evrlind': EVRLIND,
    'evrsdir2': EVRSDIR2,
    'evrsnondir2': EVRSNONDIR2,
    'movertbs': MOVERTBS,
    'ntheta5': NTHETA5,
    'sm': SM,
    'sr': SR,
    'vk1': VK1,
    'vk2': VK2,
    'vk3' : VK3,
    'vkdir': VKDIR,
}

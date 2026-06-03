"""
Module: __init__.py (for the strat package)

Entry point for the `strat` package. Imports strategy classes that are
in use (present in active weight files) and exposes them via strats_dict.
"""
from .evrl_btst import EVRLBTST
from .evrl_ind import EVRLIND
from .evrs_dir2 import EVRSDIR2
from .evrs_nondir2 import EVRSNONDIR2
from .ntheta5 import NTHETA5
from .vk1 import VK1
from .vk2 import VK2
from .vk_dir import VKDIR
from .pos_atbsdir2 import POSATBSDIR2
from .pos_atbsnondir import POSATBSNONDIR
from .pos_psar import PSAR
from .vk3 import VK3

strats_dict = {
    'vk3' : VK3,
    'psar' : PSAR,
    'posatbsnondir' : POSATBSNONDIR,
    'posatbsdir2': POSATBSDIR2,
    'evrlbtst': EVRLBTST,
    'evrlind': EVRLIND,
    'evrsdir2': EVRSDIR2,
    'evrsnondir2': EVRSNONDIR2,
    'ntheta5': NTHETA5,
    'vk1': VK1,
    'vk2': VK2,
    'vkdir': VKDIR,
}

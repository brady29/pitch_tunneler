# libs/features.py
# Placeholder for physics helpers (we'll implement later)

import math

TUNNEL_DISTANCE_FT = 23.8
PLATE_DISTANCE_FT  = 60.5

def distance_3d(a, b):
    return math.sqrt((a[0]-b[0])**2 + (a[1]-b[1])**2 + (a[2]-b[2])**2)

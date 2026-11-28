"""Saltwick: a crescent one-grid island wrapped around an east-facing bay.

The west and north backside is cliffed coast. The beaches face the bay.
Satellite Dish stands on the western plateau, the Lighthouse on the NE rock stack, and the Sulfur Quarry on an SW islet
whose beach faces the main island. Oil rigs sit in the NE and SE corners.
Build: python tools/build.py saltwick [--until stage] [--export]
"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from rustmap.gen import IslandSpec, Blob, Pad
from rustmap.decor import (Decor, coast_path, TREES_TEMPERATE, TREES_EDGE, BUSHES, ROCKS_MED, ROCKS_SMALL,
                           CLUTTER_ROCKS, LOOT_BARRELS, LOOT_CRATES, ORES)

SEED = 1234
FOCUS = (-20, 10, 440)          # centre x, z, size of the zoom snapshot
MAIN = (-40, 5)                 # main island centre
QUARRY = (-360, -365)

SPEC = IslandSpec(
    size=1000, seed=7, cliff_height=11,
    cliff_arcs=[
        (MAIN[0], MAIN[1], 300, 120, 260),          # main island backside (W/N)
        (QUARRY[0], QUARRY[1], 225, 110, 110),      # quarry islet: cliffs outward (SW), beach toward main island
        (165, 128, 45, 150, 45),                    # lighthouse stack: mostly cliff, small landing on its SW
    ],
    blobs=[
        Blob(MAIN[0], MAIN[1], 133, peak=9, plateau=0.5, rough=0.24, sx=1.05, sz=1.0),
        Blob(-110, 70, 50, peak=12, plateau=0.3, rough=0.3),                      # NW high ground
        Blob(88, -5, 64, carve=True, floor=-6, rough=0.15, sx=1.0, sz=1.15),      # the bay
        Blob(165, 128, 22, peak=9, plateau=0.8, rough=0.25),                      # lighthouse rock
        Blob(-185, -150, 13, peak=6, plateau=0.4, rough=0.35),
        Blob(60, -180, 11, peak=5, plateau=0.4, rough=0.35),
        Blob(-70, 195, 9, peak=4, plateau=0.4, rough=0.4),
        Blob(QUARRY[0], QUARRY[1], 46, peak=6.5, plateau=0.45, rough=0.32, sx=1.25, sz=0.9, turn=35),
        Blob(QUARRY[0] + 38, QUARRY[1] + 30, 20, peak=4, plateau=0.3, rough=0.35),  # quarry spit toward main island
    ],
    pads=[
        Pad(-78, -8, 52, 10.0, fade=30),       # Satellite Dish
        Pad(165, 128, 14, 8.0, fade=8),        # Lighthouse
        Pad(QUARRY[0], QUARRY[1], 22, 6.0, fade=16),
        Pad(215, -10, 42, -10.0, fade=40),     # flat seabed under the floating safe zone (matches Bridge)
    ],
)

MON = "assets/bundled/prefabs/autospawn/monument/"
MONUMENTS = [
    dict(path=MON + "small/satellite_dish.prefab", position=[-78, -8], rotation=[0, 200, 0]),
    dict(path=MON + "lighthouse/lighthouse.prefab", position=[165, 128], rotation=[0, 225, 0]),
    dict(path=MON + "small/mining_quarry_a.prefab", position=[QUARRY[0], QUARRY[1]], rotation=[0, 30, 0]),
    dict(path=MON + "offshore/oilrig_1.prefab", position=[380, 0, -390], rotation=[0, 45, 0], modifiers=[]),
    dict(path=MON + "offshore/oilrig_2.prefab", position=[390, 0, 380], rotation=[0, 320, 0], modifiers=[]),
]
BAKE = False

SAFEZONE_AT = (215, -10)
KITS = [  # LoneRust standard floating safe zone (from Bridge V2.3), minus the walkway that linked it to Bridge's island
    dict(kit="lr_safezone", name="LR Safezone", at=list(SAFEZONE_AT),
         filter=lambda i: i["offset"][0] >= -38 and abs(i["offset"][2]) <= 32),
]

PROBES = [
    dict(name="bay stays water", expect="water", points=[[60, -5], [90, -5], [110, 30], [110, -40], [75, 40], [75, -50]]),
    dict(name="crescent horns land", expect="land", points=[[60, 85], [40, -95]]),
    dict(name="island interior land", expect="land", points=[[-120, 0], [-40, 80], [-40, -100]]),
    dict(name="quarry islet land", expect="land", points=[[QUARRY[0], QUARRY[1]], [QUARRY[0] + 35, QUARRY[1] + 25]]),
    dict(name="map edge deep", expect="water", max_y=-30, points=[[-480, 0], [480, 0], [0, 480], [0, -480]]),
    dict(name="rigs in deep water", expect="water", max_y=-25, points=[[380, -390], [390, 380]]),
    dict(name="safezone in open water", expect="water", max_y=-6, points=[[215, -10], [185, -10], [245, -10], [215, -35], [215, 15]]),
]

STEPS_TERRAIN = ["Topology Map", "Splat Map"]
STEPS_DECOR = ["Ocean Topology 1", "Cliff Topology 1", "Coastal Cliffs", "Coastal Cliffs Small",
               "Coastal Rocks Large", "Rock Formations", "Medium Rock Formations",
               "Ocean Topology 2", "Cliff Topology 2", "Clutter Topology", "Underwater Labs", "Underwater Entrances"]

FORESTS = [  # x, z, radius, trees
    (-112, 78, 36, 22),
    (-10, 100, 28, 14),
    (-60, -110, 30, 16),
    (28, -80, 16, 7),
    (-160, -20, 20, 8),
]
NO = ["monument", "beach", "ocean"]


def post_decor(r, report, h):
    """Order matters: min_distance is measured against everything already placed,
    so sparse, large items go first and dense small items (bushes, clutter) last."""
    d = Decor(r, seed=SEED)
    size = SPEC.size
    cliff_coast = coast_path(h, size, MAIN, 215, 385, step_deg=4, level=1.0, inset=9)
    bay_coast = coast_path(h, size, MAIN, 25, 160, step_deg=4, level=0.5, inset=7)
    report["paths"] = {"cliff_coast": len(cliff_coast), "bay_coast": len(bay_coast)}
    isl = dict(shape="circle", center_x=MAIN[0], center_z=MAIN[1])

    # 1. big rocks
    d.scatter("cliff-top rocks", ROCKS_MED, count=12, shape="path", points=cliff_coast, width=18,
              min_distance=14, min_height=1, avoid_topology=["monument"], align_to_ground=True)
    d.scatter("interior rocks med", ROCKS_MED, count=6, radius=120, min_distance=28, min_height=4, max_slope=20,
              avoid_topology=["monument", "beach"], align_to_ground=True, **isl)
    d.scatter("interior rocks small", ROCKS_SMALL, count=14, radius=135, min_distance=12, min_height=3,
              avoid_topology=["monument", "beach"], align_to_ground=True, **isl)
    # 2. loot + ores (2x one-grid density)
    d.scatter("crates inland", LOOT_CRATES, count=30, radius=135, min_distance=11, min_height=3, max_slope=20,
              avoid_topology=["monument", "beach"], **isl)
    d.scatter("barrels inland", LOOT_BARRELS, count=42, radius=140, min_distance=8, min_height=2, max_slope=25,
              avoid_topology=["monument"], **isl)
    d.scatter("beach barrels (bay)", LOOT_BARRELS, count=20, shape="path", points=bay_coast, width=12,
              min_distance=10, min_height=0.3, avoid_topology=["monument"])
    d.scatter("ores cliff band", ORES, count=16, shape="path", points=cliff_coast, width=24, min_distance=10,
              min_height=1, avoid_topology=["monument"])
    d.scatter("ores interior", ORES, count=12, radius=130, min_distance=10, min_height=3,
              avoid_topology=["monument", "beach"], **isl)
    d.scatter("ores quarry islet", ORES, count=7, shape="circle", center_x=QUARRY[0], center_z=QUARRY[1], radius=55,
              min_distance=10, min_height=1, avoid_topology=["monument"])
    for i, (x, z, rad) in enumerate([(-185, -150, 14), (60, -180, 12), (-70, 195, 10)]):
        d.scatter(f"islet {i} rocks", ROCKS_SMALL, count=2, shape="circle", center_x=x, center_z=z, radius=rad,
                  min_distance=6, min_height=0.5, align_to_ground=True)
        d.scatter(f"islet {i} barrel", LOOT_BARRELS, count=1, shape="circle", center_x=x, center_z=z, radius=rad * 0.6, min_height=0.5)
    # 3. forests
    for x, z, rad, n in FORESTS:
        d.paint(f"forest splat {x},{z}", layer="splat", splat="forest", strength=0.6, shape="circle", center_x=x, center_z=z, radius=rad)
        d.paint(f"forest topo {x},{z}", layer="topology", topology=["forest"], shape="circle", center_x=x, center_z=z, radius=rad * 0.9)
        d.scatter(f"trees {x},{z}", TREES_TEMPERATE, count=n, shape="circle", center_x=x, center_z=z, radius=rad,
                  min_distance=5.5, max_slope=28, min_height=3, avoid_topology=NO)
        d.scatter(f"edge trees {x},{z}", TREES_EDGE, count=max(4, n // 4), shape="circle", center_x=x, center_z=z, radius=rad + 14,
                  min_distance=7, max_slope=28, min_height=3, avoid_topology=NO)
    # 4. dense small stuff last
    d.scatter("bushes main", BUSHES, count=170, radius=160, min_distance=4.5, max_slope=30, min_height=2.5,
              avoid_topology=["monument", "ocean"], **isl)
    d.scatter("clutter rocks", CLUTTER_ROCKS, count=40, radius=150, min_distance=5, min_height=1.5,
              avoid_topology=["monument"], align_to_ground=True, **isl)
    d.scatter("quarry islet bushes", BUSHES, count=18, shape="circle", center_x=QUARRY[0], center_z=QUARRY[1], radius=55,
              min_distance=5, min_height=1.5, avoid_topology=["monument"])
    # players spawn on beach topology: keep it on the main island only (as the LoneRust references do)
    for x, z, rad in [(-185, -150, 30), (60, -180, 28), (-70, 195, 26), (165, 128, 45), (QUARRY[0] + 15, QUARRY[1] + 10, 85)]:
        d.paint(f"no beach {x},{z}", layer="topology", topology=["beach"], mode="remove", shape="circle", center_x=x, center_z=z, radius=rad)
    report["decor"] = d.log


VIEWS = [
    dict(name="a_overview_s", args=dict(position=[-20, 140, -420], look_at=[-30, 0, 20])),
    dict(name="b_bay_from_east", args=dict(position=[260, 35, -30], look_at=[-30, 5, 10])),
    dict(name="c_cliffs_from_nw", args=dict(position=[-290, 22, 210], look_at=[-120, 6, 60])),
    dict(name="d_dish_close", args=dict(position=[45, 30, -45], look_at=[-78, 8, -8])),
    dict(name="e_forest_edge", args=dict(position=[-40, 13, 60], look_at=[-118, 8, 82])),
    dict(name="f_quarry", args=dict(position=[-260, 30, -290], look_at=[QUARRY[0], 4, QUARRY[1]])),
    dict(name="g_lighthouse", args=dict(position=[230, 22, 60], look_at=[165, 10, 128])),
    dict(name="i_safezone", args=dict(position=[150, 18, -75], look_at=[215, 3, -10])),
    dict(name="j_safezone_to_bay", args=dict(position=[260, 30, 20], look_at=[40, 3, -5])),
    dict(name="h_bay_beach", args=dict(position=[95, 4, 25], look_at=[30, 2, -30])),
    dict(name="k_safezone_deck", args=dict(position=[203, 4.5, -18], look_at=[225, 2, 0])),
    dict(name="l_safezone_waterline", args=dict(position=[255, 1.2, -40], look_at=[215, 1, -10])),
]

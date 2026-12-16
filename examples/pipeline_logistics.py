"""Example pipeline file for the CLI: `cleave run --pipeline examples/pipeline_logistics.py ...`"""
from logistics import clean_heavy, cost_share, route_stats

from cleave import Stage

STAGES = [
    Stage("clean", clean_heavy),
    Stage("route_stats", route_stats),
    Stage("cost_share", cost_share),
]

from traversal_common import run_fan
SOURCE_NODE="C000001" # graph node fan-out includes semantic edges? See direct transfer edges note below.
# For an account transfer degree, use an account node.
SOURCE_NODE="A000001"; print("run_id",run_fan(SOURCE_NODE,"out"))

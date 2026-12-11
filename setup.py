from setuptools import setup

# Keep package builds separate from the legacy files under build/lib.
setup(options={"build": {"build_base": "build/package"}})

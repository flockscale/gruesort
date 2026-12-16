import platform

from Cython.Build import cythonize
from setuptools import Extension, setup

flags = ["-O3", "-std=c++17"]
if platform.machine().lower() in ("aarch64", "arm64"):
    flags.append("-mcpu=native")  # as in the record runs: compile on the machine type that will run it
setup(ext_modules=cythonize(
    [Extension("gsortlib.gsortlib", ["src/gsortlib/gsortlib.pyx"], language="c++",
               depends=["src/gsortlib/kernel.hpp"], extra_compile_args=flags)], language_level=3))

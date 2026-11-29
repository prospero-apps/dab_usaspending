from setuptools import setup, find_packages

setup(
    name="dab_usaspending",
    version="0.0.2",
    description="the code in the src directory of the project",
    author="Kamil Pakula",
    packages=find_packages(where="./src"),
    package_dir={"": "./src"},
    install_requires=["setuptools"],
    entry_points={
        "packages":[
            "main=dab_usaspending.main:main"
        ]
    }
)
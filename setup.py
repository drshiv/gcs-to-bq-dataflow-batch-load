# setup.py
import setuptools

setuptools.setup(
    name='gcs-to-bq-etl',
    version='1.0.0',
    # Dataflow will automatically pull dependencies from requirements.txt via the command-line flag
    packages=setuptools.find_packages(),
)
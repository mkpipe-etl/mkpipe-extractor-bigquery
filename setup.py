from setuptools import setup, find_packages

setup(
    name='mkpipe-extractor-bigquery',
    version='0.11.3',
    license='Apache License 2.0',
    packages=find_packages(exclude=['tests', 'scripts', 'deploy', 'install_jars.py']),
    install_requires=['mkpipe>=0.36.2'],
    include_package_data=True,
    entry_points={
        'mkpipe.extractors': [
            'bigquery = mkpipe_extractor_bigquery:BigQueryExtractor',
        ],
    },
    description='Google BigQuery extractor for mkpipe.',
    author='Metin Karakus',
    author_email='metin_karakus@yahoo.com',
    python_requires='>=3.9',
)

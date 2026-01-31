# app_stream
> aplikasi untuk produce dan konsume data streaming menggunakan kafka dan melakukan aggregation data setiap 1 menit

# Running dan Preparation 
> Create Conda env 
- conda create -n kafka_project python=3.10 -y
- conda activate kafka_project

> Install library / package
- pip install -r requirements.txt

> Running Producer jalankan terminal 1
- python main.py --produce
- or  /Users/chumsuke/anaconda3/envs/kafka_project/bin/python main.py --produce

> Running Consumer jalankan terminal 2
- python main.py --consume
- or /Users/chumsuke/anaconda3/envs/kafka_project/bin/python main.py --consume

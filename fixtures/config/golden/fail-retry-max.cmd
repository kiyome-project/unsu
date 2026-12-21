consul agent -server -bootstrap-expect=3 -data-dir=/tmp/d -bind=127.0.0.1 -node=n1 -retry-join=10.0.0.1 -retry-max=2 -retry-interval=1s

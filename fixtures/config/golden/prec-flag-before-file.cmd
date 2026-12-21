consul agent -server -bootstrap -bind=127.0.0.1 -data-dir=/tmp/d -node-id=00000000-0000-4000-8000-0000000000a1 -datacenter=clidc -node=clinode -retry-join=10.0.0.9 -config-file=/cfg/p1.json

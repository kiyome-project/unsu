consul agent -server -bootstrap -bind=127.0.0.1 -data-dir=/tmp/d -node=n1 -node-id=00000000-0000-4000-8000-0000000000a1 -hcl=reconnect_timeout\ =\ \"8h\"\ reconnect_timeout_wan\ =\ \"9h\"

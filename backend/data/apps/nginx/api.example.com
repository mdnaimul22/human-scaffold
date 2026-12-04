upstream backend_servers_api_example_com {
    server 127.0.0.1:8000;
    keepalive 64;
}

limit_req_zone $binary_remote_addr zone=api_limit_zone_api_example_com:10m rate=10r/s;

server {
    server_name api.example.com;
    include snippets/bot_block.conf;

    

    location /health {
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_pass http://backend_servers_api_example_com/health;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
    }

    location / {
        limit_req zone=api_limit_zone_api_example_com burst=20 nodelay;

        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_pass http://backend_servers_api_example_com;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }

    listen 80;
}



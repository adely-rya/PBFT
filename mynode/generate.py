import sys
import yaml

def generate_compose(node_count, client_count):
    services = {}

    # Node1 ~ NodeN
    for i in range(1, node_count + 1):
        services[f"node{i}"] = {
            "build": ".",
            "container_name": f"node{i}",
            "environment": [
                f"NODE_NAME=node{i}",
                "NODE_PORT=8888",
                f"NODE_TOTAL={node_count}",
                f"CLIENT_TOTAL={client_count}",
                "ROLE=node"
            ],
            "volumes": [
                f"./logs:/var/log/"
            ],
            "networks": {
                "mynet": {
                    "ipv4_address": f"172.20.0.{i + 1}"
                }
            }
        }

    # Client1 ~ ClientM
    client_ip_start = 201
    for i in range(1, client_count + 1):
        services[f"client{i}"] = {
            "build": ".",
            "container_name": f"client{i}",
            "environment": [
                f"NODE_NAME=client{i}",
                "NODE_PORT=8888",
                f"NODE_TOTAL={node_count}",
                f"CLIENT_TOTAL={client_count}",
                "ROLE=client"
            ],
            "volumes": [
                f"./logs:/var/log/"
            ],
            "networks": {
                "mynet": {
                    "ipv4_address": f"172.20.0.{client_ip_start + i - 1}"
                }
            }
        }

    compose = {
        "version": "3.9",
        "services": services,
        "networks": {
            "mynet": {
                "driver": "bridge",
                "ipam": {
                    "config": [
                        {"subnet": "172.20.0.0/16"}
                    ]
                }
            }
        }
    }

    with open("docker-compose.yml", "w") as f:
        yaml.dump(compose, f, default_flow_style=False, sort_keys=False)

    print(f"Generated docker-compose.yml for {node_count} nodes and {client_count} clients.")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("使い方: python generate.py <ノード数> <クライアント数>")
        sys.exit(1)

    node_n = int(sys.argv[1])
    client_n = int(sys.argv[2])

    generate_compose(node_n, client_n)

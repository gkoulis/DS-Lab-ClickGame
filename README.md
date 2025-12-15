DS Lab Click Game (example)
===

![screenshot](assets/Screenshot-2025-12-16-00-09-08.png)

---

Clone the repository:

```shell
git clone https://github.com/gkoulis/DS-Lab-ClickGame.git
```

---

Run the example:

```shell
cd DS-Lab-ClickGame
docker compose -f src/broker/docker-compose.yml up -d
cd gateway
./mvnw clean package
cd ..
cd worker
./mvnw clean package
cd ..
java -jar src/gateway/target/gateway-0.0.1-SNAPSHOT.jar
java -jar src/worker/target/worker-0.0.1-SNAPSHOT.jar
java -jar src/worker/target/worker-0.0.1-SNAPSHOT.jar
```

---

Open in browser:
- [localhost:8081](http://localhost:8081)
- [localhost:8080](http://localhost:8080)

---

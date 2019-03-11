The Apache Flink SQL Training is based on the Flink's SQL CLI client, an interactive client to submit SQL queries to Flink and visualize the results. The training assumes basic knowledge of SQL. You will not need to write Java or Scala code or use an IDE. 

The training environment is set up using Docker Compose. The Docker Compose setup consists of multiple Docker containers that run different services: 

* a Flink SQL client container to submit queries and visualize their results,
* a Flink master and a Flink worker container to execute queries,
* an Apache Kafka container to produce input streams and consume result streams,
* an Apache Zookeeper container (required by Kafka), and
* an ElasticSearch container to maintain an external materialized table.

All containers are started from images that are publicly available on Docker Hub.

# Requirements

* **You need to have [Docker](https://www.docker.com) installed on your machine.**

Docker is available for Linux, MacOS, and Windows.

# Getting the Docker Compose Configuration

Docker Compose environments are configured with a YAML file. The default path of the file is `docker-compose.yml`.

Get the configuration file for the training environment by cloning our Git repository

```
git clone https://github.com/dataartisans/sql-training
```

or downloading the [configuration file](https://raw.githubusercontent.com/dataArtisans/sql-training/master/docker-compose.yml) directly.

# Starting the Training Environment

To run the training environment, the Docker engine needs to run on your machine.

Moreover, all required Docker images need to be present in the local image store. Docker will automatically check for missing images and download them from [Docker Hub](http://hub.docker.com). It will take a couple of minutes to download all required images (approx. 2.3 GB) when you run the command for the first time. Once the images are available, the environment starts in a few seconds.

----
**Note:** If you attend an on-site training, we distribute USB drives that contain all Docker images to avoid stressing the conference WiFi. Once you plugged the USB drive in, run the following command to load all Docker images into your local image store.

```
docker load -i <PATH-TO-USB-DRIVE>/sql-training/docker-images.tar
```
----

In order to start the training environment, open a terminal (Windows users can use `cmd`), enter the directory that contains the `docker-compose.yml` file, and run the following command(s).

* **Linux & MacOS**

```bash
docker-compose up -d
```

* **Windows**

```
set COMPOSE_CONVERT_WINDOWS_PATHS=1
docker-compose up -d
```

----

The `docker-compose` command starts all containers of the Docker Compose configuration in detached mode.
You can check if the environment run, by accessing Flink's web UI at [http://localhost:8081](http://localhost:8081).

# Entering the SQL CLI client

To enter the SQL CLI client run:

```bash
docker-compose exec sql-client ./sql-client.sh
```

The command starts the SQL CLI client in the container.
You should see the welcome screen of the CLI client.

```

                                   ▒▓██▓██▒
                               ▓████▒▒█▓▒▓███▓▒
                            ▓███▓░░        ▒▒▒▓██▒  ▒
                          ░██▒   ▒▒▓▓█▓▓▒░      ▒████
                          ██▒         ░▒▓███▒    ▒█▒█▒
                            ░▓█            ███   ▓░▒██
                              ▓█       ▒▒▒▒▒▓██▓░▒░▓▓█
                            █░ █   ▒▒░       ███▓▓█ ▒█▒▒▒
                            ████░   ▒▓█▓      ██▒▒▒ ▓███▒
                         ░▒█▓▓██       ▓█▒    ▓█▒▓██▓ ░█░
                   ▓░▒▓████▒ ██         ▒█    █▓░▒█▒░▒█▒
                  ███▓░██▓  ▓█           █   █▓ ▒▓█▓▓█▒
                ░██▓  ░█░            █  █▒ ▒█████▓▒ ██▓░▒
               ███░ ░ █░          ▓ ░█ █████▒░░    ░█░▓  ▓░
              ██▓█ ▒▒▓▒          ▓███████▓░       ▒█▒ ▒▓ ▓██▓
           ▒██▓ ▓█ █▓█       ░▒█████▓▓▒░         ██▒▒  █ ▒  ▓█▒
           ▓█▓  ▓█ ██▓ ░▓▓▓▓▓▓▓▒              ▒██▓           ░█▒
           ▓█    █ ▓███▓▒░              ░▓▓▓███▓          ░▒░ ▓█
           ██▓    ██▒    ░▒▓▓███▓▓▓▓▓██████▓▒            ▓███  █
          ▓███▒ ███   ░▓▓▒░░   ░▓████▓░                  ░▒▓▒  █▓
          █▓▒▒▓▓██  ░▒▒░░░▒▒▒▒▓██▓░                            █▓
          ██ ▓░▒█   ▓▓▓▓▒░░  ▒█▓       ▒▓▓██▓    ▓▒          ▒▒▓
          ▓█▓ ▓▒█  █▓░  ░▒▓▓██▒            ░▓█▒   ▒▒▒░▒▒▓█████▒
           ██░ ▓█▒█▒  ▒▓▓▒  ▓█                █░      ░░░░   ░█▒
           ▓█   ▒█▓   ░     █░                ▒█              █▓
            █▓   ██         █░                 ▓▓        ▒█▓▓▓▒█░
             █▓ ░▓██░       ▓▒                  ▓█▓▒░░░▒▓█░    ▒█
              ██   ▓█▓░      ▒                    ░▒█▒██▒      ▓▓
               ▓█▒   ▒█▓▒░                         ▒▒ █▒█▓▒▒░░▒██
                ░██▒    ▒▓▓▒                     ▓██▓▒█▒ ░▓▓▓▓▒█▓
                  ░▓██▒                          ▓░  ▒█▓█  ░░▒▒▒
                      ▒▓▓▓▓▓▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒░░▓▓  ▓░▒█░
          
    ______ _ _       _       _____  ____  _         _____ _ _            _  BETA   
   |  ____| (_)     | |     / ____|/ __ \| |       / ____| (_)          | |  
   | |__  | |_ _ __ | | __ | (___ | |  | | |      | |    | |_  ___ _ __ | |_ 
   |  __| | | | '_ \| |/ /  \___ \| |  | | |      | |    | | |/ _ \ '_ \| __|
   | |    | | | | | |   <   ____) | |__| | |____  | |____| | |  __/ | | | |_ 
   |_|    |_|_|_| |_|_|\_\ |_____/ \___\_\______|  \_____|_|_|\___|_| |_|\__|
          
        Welcome! Enter HELP to list all available commands. QUIT to exit.
```

# Running a Simple Query

To execute a simple query run

```bash
SELECT * FROM TaxiRides;
```

The CLI client will enter the result visualization mode and display the results.

```bash
rideId                    taxiId                  driverId                   isStart                       lon                       lat                   rowTime                    psgCnt
  9002                2013005566                2013005563                      true                 -73.97846                 40.734467     2013-01-01 00:23:00.0                         5
  9003                2013003795                2013003792                      true                   -73.974                 40.791603     2013-01-01 00:23:00.0                         3
  9004                2013000895                2013000892                      true                 -73.95546                 40.779606     2013-01-01 00:23:00.0                         1
  9005                2013002232                2013002229                      true                 -73.93547                 40.815697     2013-01-01 00:23:00.0                         1
  9006                2013002618                2013002615                      true                       0.0                       0.0     2013-01-01 00:23:00.0                         1
  9007                2013006963                2013006959                      true                -73.973404                  40.76393     2013-01-01 00:23:00.0                         1
  9008                2013006964                2013006960                      true                -74.004845                 40.718998     2013-01-01 00:23:00.0                         1
```

Flink's web UI lists the running query at [http://localhost:8081](http://localhost:8081).

To leave the result visualization mode and terminate the query hit `q`.

# Shutting Down the Training Environment

You can leave the SQL CLI client by typing `quit` or `exit`.

The training environment is shut down by running

```bash
docker-compose down
```

# Troubleshooting

If the training environment becomes unresponsive, restart the Docker engine, and to provide more resources to Docker. 

We have made good experiences with running Docker at 4 GB memory and 3-4 CPU cores.
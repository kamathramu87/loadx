FROM mcr.microsoft.com/devcontainers/python:1-3.11-bullseye

# Java 17 runs both PySpark 3.5 and 4. It is found on the PATH, so this works on Intel and ARM.
RUN apt-get update && apt-get install -y wget openjdk-17-jre-headless

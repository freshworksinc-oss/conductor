#
# conductor:ui - Conductor UI (legacy ui/, tenant)
#
# Base image: Freshworks RapidFort-curated Node 22 on Alpine 3.21 (non-FIPS) from the internal ECR; OS patches
# come from the curated image. The build host must be logged in first (the Jenkins job does this):
#   aws ecr get-login-password --region us-east-1 | podman login --username AWS --password-stdin 396420358689.dkr.ecr.us-east-1.amazonaws.com
# Use ...alpine3.21-fips-rfcurated-latest for FIPS. Alpine is kept on purpose: the infra Dockerfile on top
# uses Alpine addgroup/adduser. There is no curated Node 20; the previous base was node:20-alpine.
FROM 396420358689.dkr.ecr.us-east-1.amazonaws.com/rfcurated:node-22.24.0-alpine3.21-rfcurated-latest
LABEL maintainer="Freshworks <search-team@freshworks.com>"

# Install the required packages for the node build
# to run on alpine
RUN apk update && apk add --no-cache python3 py3-pip make g++

WORKDIR /usr/src/app

COPY ./ui/package.json ./

RUN yarn install && mkdir -p public && cp -r node_modules/monaco-editor public/

COPY ./ui .

ENV REACT_APP_MONACO_EDITOR_USING_CDN=false
ENV REACT_APP_ENABLE_ERRORS_INSPECTOR=true
# Same-host ui switch (auth-proxy conductor-ui-variant cookie); off unless build-arg set.
ARG REACT_APP_UI_VARIANT_COOKIE_ENABLED=true
ENV REACT_APP_UI_VARIANT_COOKIE_ENABLED=${REACT_APP_UI_VARIANT_COOKIE_ENABLED}
CMD [ "yarn", "start" ]

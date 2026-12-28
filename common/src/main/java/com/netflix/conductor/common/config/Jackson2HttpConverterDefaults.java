/*
 * Copyright 2026 Conductor Authors.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.netflix.conductor.common.config;

import java.util.Map;

import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

/**
 * Keeps Conductor's HTTP message conversion on Jackson 2.
 *
 * <p>Spring Boot 4 prefers Jackson 3 ({@code tools.jackson}) when it is on the classpath, but every
 * Conductor model, mixin and module is written against Jackson 2 ({@code com.fasterxml.jackson}). A
 * Jackson 3 converter cannot bind those types (for example it cannot build a Jackson 2 {@code
 * JsonNode}), so the preference is set for every Conductor context rather than only in the server's
 * {@code application.properties}.
 *
 * <p>The value is registered with the lowest precedence, so any explicit {@code
 * spring.http.converters.preferred-json-mapper} setting still wins.
 */
public class Jackson2HttpConverterDefaults implements EnvironmentPostProcessor {

    static final String PROPERTY_SOURCE_NAME = "conductorJackson2HttpConverterDefaults";
    static final String PREFERRED_JSON_MAPPER = "spring.http.converters.preferred-json-mapper";

    @Override
    public void postProcessEnvironment(
            ConfigurableEnvironment environment, SpringApplication application) {
        if (environment.getPropertySources().contains(PROPERTY_SOURCE_NAME)) {
            return;
        }
        environment
                .getPropertySources()
                .addLast(
                        new MapPropertySource(
                                PROPERTY_SOURCE_NAME, Map.of(PREFERRED_JSON_MAPPER, "jackson2")));
    }
}

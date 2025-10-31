package io.confluent.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Utility for safely reading YAML files into Java objects.
 */
public class YamlMapper {

    private static final ObjectMapper yamlMapper = new ObjectMapper(new YAMLFactory());

    /**
     * Reads a YAML file and maps it into the provided class.
     *
     * @param filePath Path to the YAML file
     * @param clazz    Target class type
     * @param <T>      Generic type
     * @return Mapped object of type T
     */
    public static <T> T readYaml(String filePath, Class<T> clazz) {
        Path path = Path.of(filePath);

        // File existence check
        if (!Files.exists(path)) {
            throw new IllegalArgumentException("YAML file not found: " + filePath);
        }

        // Is it a regular readable file?
        if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
            throw new IllegalArgumentException("YAML file is not readable: " + filePath);
        }

        try {
            return yamlMapper.readValue(new File(filePath), clazz);
        } catch (IOException e) {
            throw new RuntimeException("Failed to read YAML file: " + filePath, e);
        }
    }

    /**
     * Reads YAML from a string and maps it into the provided class.
     *
     * @param yamlContent YAML content as string
     * @param clazz       Target class type
     * @param <T>         Generic type
     * @return Mapped object of type T
     */
    public static <T> T readYamlFromString(String yamlContent, Class<T> clazz) {
        try {
            return yamlMapper.readValue(yamlContent, clazz);
        } catch (IOException e) {
            throw new RuntimeException("Failed to parse YAML string", e);
        }
    }
}

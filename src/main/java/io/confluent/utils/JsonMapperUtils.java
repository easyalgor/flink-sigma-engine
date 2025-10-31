package io.confluent.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Optional;

/**
 * Utility for safely reading JSON files or strings into Java objects.
 */
public class JsonMapperUtils {

    private static final ObjectMapper jsonMapper = new ObjectMapper();

    /**
     * Reads a JSON file and maps it into the provided class.
     *
     * @param filePath Path to the JSON file
     * @param clazz    Target class type
     * @param <T>      Generic type
     * @return Mapped object of type T
     */
    public static <T> T readJson(String filePath, Class<T> clazz) {
        Path path = Path.of(filePath);

        // File existence check
        if (!Files.exists(path)) {
            throw new IllegalArgumentException("JSON file not found: " + filePath);
        }

        // Is it a regular readable file?
        if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
            throw new IllegalArgumentException("JSON file is not readable: " + filePath);
        }

        try {
            return jsonMapper.readValue(new File(filePath), clazz);
        } catch (IOException e) {
            throw new RuntimeException("Failed to read JSON file: " + filePath, e);
        }
    }

    public static String writeValueAsString(LinkedHashMap<?, ?> data) {
        return data.toString();
    }

    /**
     * Reads JSON from a string and maps it into the provided class.
     *
     * @param jsonContent JSON content as string
     * @param clazz       Target class type
     * @param <T>         Generic type
     * @return Mapped object of type T
     */
    public static <T> T readJsonFromString(String jsonContent, Class<T> clazz) {
        try {
            return jsonMapper.readValue(jsonContent, clazz);
        } catch (IOException e) {
            throw new RuntimeException("Failed to parse JSON string", e);
        }
    }

    /**
     * Fetches a nested field value from a JSON string using dot-notation.
     *
     * Example:
     * getNestedField("{\"a\":{\"b\":{\"c\":10}}}", "a.b.c") -> "10"
     *
     * @param jsonContent JSON as String
     * @param fieldPath   Nested path using dots (e.g. "a.b.c")
     * @return Optional containing the field value as String, or empty if not found
     */
    public static Optional<String> getNestedField(String jsonContent, String fieldPath) {
        try {
            JsonNode root = jsonMapper.readTree(jsonContent);
            String[] pathParts = fieldPath.split("\\.");

            JsonNode currentNode = root;
            for (String part : pathParts) {
                if (currentNode == null)
                    return Optional.empty();
                currentNode = currentNode.get(part);
            }

            if (currentNode == null || currentNode.isNull()) {
                return Optional.empty();
            }

            // Return value as text (handles numbers, booleans, strings, arrays)
            if (currentNode.isValueNode()) {
                return Optional.of(currentNode.asText());
            } else {
                return Optional.of(currentNode.toString());
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to fetch nested field from JSON", e);
        }
    }

}

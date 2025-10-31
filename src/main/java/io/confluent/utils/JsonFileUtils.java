package io.confluent.utils;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Utility class for reading JSON files into Java objects using Jackson.
 */
public class JsonFileUtils {

    private static final ObjectMapper mapper = new ObjectMapper();
    private static final JsonFactory factory = new JsonFactory();

    private JsonFileUtils() {
        // private constructor to prevent instantiation
    }

    /**
     * Reads a single JSON file and maps it to the specified class.
     *
     * @param file  JSON file to read
     * @param clazz Target class
     * @param <T>   Type of the target class
     * @return Object of type T
     * @throws IOException if reading or mapping fails
     */
    public static <T> T readJsonFile(File file, Class<T> clazz) throws IOException {
        try (JsonParser parser = factory.createParser(file)) {
            return mapper.readValue(parser, clazz);
        }
    }

    /**
     * Reads all JSON files in a directory and maps them to the specified class.
     *
     * @param dir   Directory containing JSON files
     * @param clazz Target class
     * @param <T>   Type of the target class
     * @return List of objects of type T
     * @throws IOException if reading or mapping fails
     */
    public static <T> List<T> readJsonFilesFromDirectory(File dir, Class<T> clazz) throws IOException {
        if (!dir.isDirectory()) {
            throw new IllegalArgumentException("Provided path is not a directory: " + dir.getAbsolutePath());
        }

        List<T> result = new ArrayList<>();
        File[] files = dir.listFiles((d, name) -> name.toLowerCase().endsWith(".json"));

        if (files != null) {
            for (File file : files) {
                result.add(readJsonFile(file, clazz));
            }
        }
        return result;
    }
}

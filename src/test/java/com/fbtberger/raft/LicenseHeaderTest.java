/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * This repository is published under the Apache License 2.0, and every source file says so
 * itself. A file that arrives from elsewhere with another header, or with none, fails here
 * rather than being found by a reader.
 */
class LicenseHeaderTest {

    private static final String APACHE = "SPDX-License-Identifier: Apache-2.0";

    // Put together from two halves, so that this file does not contain what it looks for.
    private static final String OTHER_LICENCE = "License" + "Ref-";
    private static final String RESERVED = "All rights " + "reserved";

    @Test
    void everySourceFileDeclaresApache2() throws IOException {
        List<String> offending = new ArrayList<>();
        int checked = 0;
        for (String root : List.of("src", "nondeterminism-proto/src", "sharding/src", "scripts", "gradle")) {
            Path dir = Path.of(root);
            if (!Files.isDirectory(dir)) {
                continue;
            }
            try (Stream<Path> files = Files.walk(dir)) {
                for (Path file : (Iterable<Path>) files.filter(LicenseHeaderTest::isSource)::iterator) {
                    checked++;
                    String text = Files.readString(file, StandardCharsets.UTF_8);
                    if (!text.contains(APACHE) || text.contains(OTHER_LICENCE) || text.contains(RESERVED)) {
                        offending.add(file.toString());
                    }
                }
            }
        }
        assertTrue(checked > 100, "the test must run from the repository root, but saw only " + checked + " files");
        assertEquals(List.of(), offending, "files without an Apache-2.0 header, or with another licence");
    }

    @Test
    void theRepositoryCarriesLicenceAndNotice() throws IOException {
        assertTrue(Files.readString(Path.of("LICENSE")).contains("Apache License"), "LICENSE is the Apache License");
        assertTrue(Files.readString(Path.of("LICENSE")).contains("Version 2.0, January 2004"), "LICENSE is version 2.0");
        assertTrue(Files.readString(Path.of("NOTICE")).contains("fbtBerger Technology"), "NOTICE names the copyright holder");
    }

    private static boolean isSource(Path file) {
        String name = file.getFileName().toString();
        return Files.isRegularFile(file)
                && (name.endsWith(".java") || name.endsWith(".proto") || name.endsWith(".kts") || name.endsWith(".sh"));
    }
}

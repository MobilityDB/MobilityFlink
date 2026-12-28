/*****************************************************************************
 *
 * This MobilityDB code is provided under The PostgreSQL License.
 * Copyright (c) 2020-2026, Université libre de Bruxelles and MobilityDB
 * contributors
 *
 * Permission to use, copy, modify, and distribute this software and its
 * documentation for any purpose, without fee, and without a written
 * agreement is hereby granted, provided that the above copyright notice and
 * this paragraph and the following two paragraphs appear in all copies.
 *
 * IN NO EVENT SHALL UNIVERSITE LIBRE DE BRUXELLES BE LIABLE TO ANY PARTY FOR
 * DIRECT, INDIRECT, SPECIAL, INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING
 * LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS DOCUMENTATION,
 * EVEN IF UNIVERSITE LIBRE DE BRUXELLES HAS BEEN ADVISED OF THE POSSIBILITY
 * OF SUCH DAMAGE.
 *
 * UNIVERSITE LIBRE DE BRUXELLES SPECIFICALLY DISCLAIMS ANY WARRANTIES,
 * INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY
 * AND FITNESS FOR A PARTICULAR PURPOSE. THE SOFTWARE PROVIDED HEREUNDER IS ON
 * AN "AS IS" BASIS, AND UNIVERSITE LIBRE DE BRUXELLES HAS NO OBLIGATIONS TO
 * PROVIDE MAINTENANCE, SUPPORT, UPDATES, ENHANCEMENTS, OR MODIFICATIONS.
 *
 *****************************************************************************/

package org.mobilitydb.flink.sql;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the examples of SQL_README.md, in their order and in one table environment, as a reader
 * who follows the page does: each `sql` block runs statement by statement, and the rows of its
 * last statement are those of the `text` block below it.
 */
class SqlReadmeTest {

    private static final Pattern EXAMPLE =
            Pattern.compile("```sql\n(.*?)```(?:\n\n```text\n(.*?)```)?", Pattern.DOTALL);

    /** Every row the statement emits, one line each; reads the rows as MobilityDBModuleTest#column. */
    private static String run(TableEnvironment env, String statement) throws Exception {
        StringBuilder out = new StringBuilder();
        try (CloseableIterator<Row> it = env.executeSql(statement).collect()) {
            while (it.hasNext()) {
                Row row = it.next();
                List<String> fields = new ArrayList<>();
                for (int i = 0; i < row.getArity(); i++) {
                    fields.add(String.valueOf(row.getField(i)));
                }
                out.append(String.join(" | ", fields)).append('\n');
            }
        }
        return out.toString();
    }

    @Test
    void everyExampleAnswersTheRowsPrintedBelowIt() throws Exception {
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        Matcher example = EXAMPLE.matcher(Files.readString(Path.of("..", "SQL_README.md")));
        StringBuilder expected = new StringBuilder();
        StringBuilder answered = new StringBuilder();
        int compared = 0;
        while (example.find()) {
            String rows = "";
            for (String statement : example.group(1).split(";\\s*\n")) {
                rows = run(env, statement);
            }
            if (example.group(2) != null) {
                expected.append(example.group(1)).append(example.group(2));
                answered.append(example.group(1)).append(rows);
                compared++;
            }
        }
        assertTrue(compared > 0, "SQL_README.md states no example with its rows");
        assertEquals(expected.toString(), answered.toString());
    }
}

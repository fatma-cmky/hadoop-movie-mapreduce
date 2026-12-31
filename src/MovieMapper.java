import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class MovieMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text outKey = new Text();
    private final Text outValue = new Text();
    private static final Pattern GENRE_PATTERN = Pattern.compile("'name'\\s*:\\s*'([^']+)'");

    private List<String> parseCsvLine(String line) {
        List<String> fields = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') {
                if (inQuotes && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    current.append('"');
                    i++;
                } else {
                    inQuotes = !inQuotes;
                }
            } else if (c == ',' && !inQuotes) {
                fields.add(current.toString().trim());
                current.setLength(0);
            } else {
                current.append(c);
            }
        }
        fields.add(current.toString().trim());
        return fields;
    }

    private double parseDoubleSafe(String s) {
        try {
            if (s == null || s.isEmpty()) return 0.0;
            return Double.parseDouble(s);
        } catch (NumberFormatException e) {
            return 0.0;
        }
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();
        if (key.get() == 0 && line.startsWith("adult,")) {
            return;
        }

        List<String> cols = parseCsvLine(line);
        if (cols.size() < 24) {
            return;
        }

        String genresRaw = cols.get(3);
        double budget = parseDoubleSafe(cols.get(2));
        double revenue = parseDoubleSafe(cols.get(15));
        double voteAvg = parseDoubleSafe(cols.get(22));
        double voteCount = parseDoubleSafe(cols.get(23));

        if (budget <= 0 && revenue <= 0 && voteCount <= 0) {
            return;
        }

        Matcher m = GENRE_PATTERN.matcher(genresRaw);
        String primaryGenre = "Unknown";
        if (m.find()) {
            primaryGenre = m.group(1).trim();
        }

        outKey.set(primaryGenre);
        outValue.set(budget + "," + revenue + "," + voteAvg + "," + voteCount + ",1");
        context.write(outKey, outValue);
    }
}

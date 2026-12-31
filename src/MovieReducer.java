import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class MovieReducer extends Reducer<Text, Text, Text, Text> {

    private final Text result = new Text();

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        double sumBudget = 0.0;
        double sumRevenue = 0.0;
        double sumVoteAvg = 0.0;
        long totalVotes = 0L;
        long movieCount = 0L;

        for (Text val : values) {
            String[] parts = val.toString().split(",");
            if (parts.length < 5) {
                continue;
            }
            try {
                double budget = Double.parseDouble(parts[0].trim());
                double revenue = Double.parseDouble(parts[1].trim());
                double voteAvg = Double.parseDouble(parts[2].trim());
                long votes = (long) Double.parseDouble(parts[3].trim());
                long count = Long.parseLong(parts[4].trim());

                sumBudget += budget;
                sumRevenue += revenue;
                sumVoteAvg += voteAvg;
                totalVotes += votes;
                movieCount += count;
            } catch (NumberFormatException e) {
                // Skip invalid numeric values safely
            }
        }

        if (movieCount == 0) {
            return;
        }

        double avgBudget = sumBudget / movieCount;
        double avgRevenue = sumRevenue / movieCount;
        double avgRating = sumVoteAvg / movieCount;

        String formatted = String.format(
                "count=%d | avg_budget=%.2f | avg_revenue=%.2f | avg_rating=%.2f | total_votes=%d",
                movieCount, avgBudget, avgRevenue, avgRating, totalVotes
        );
        result.set(formatted);
        context.write(key, result);
    }
}

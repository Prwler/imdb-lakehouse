-- ============================================================
-- IMDb Lakehouse — Analytical Queries
-- Run these in AWS Athena against the imdb_lakehouse database
-- ============================================================

-- Query 1: Which genres rate highest?
SELECT genre, title_count, avg_rating, total_votes
FROM imdb_lakehouse.genre_performance
ORDER BY avg_rating DESC;

-- Query 2: How has movie runtime and rating changed over the decades?
SELECT decade, movie_count, avg_runtime_mins, avg_rating
FROM imdb_lakehouse.decade_trends
ORDER BY decade;

-- Query 3: Top directors with at least 1000 avg votes (filters obscure titles)
SELECT rank, primaryName, movie_count, avg_rating, avg_votes
FROM imdb_lakehouse.director_rankings
WHERE avg_votes >= 1000
ORDER BY avg_rating DESC
LIMIT 20;

-- Query 4: Which decade produced the most movies?
SELECT decade, movie_count,
  ROUND(100.0 * movie_count / SUM(movie_count) OVER (), 2) AS pct_of_total
FROM imdb_lakehouse.decade_trends
ORDER BY movie_count DESC;

-- Query 5: Genres with the most audience engagement (total votes)
SELECT genre, title_count, avg_rating, total_votes,
  ROUND(total_votes * 1.0 / title_count, 0) AS votes_per_title
FROM imdb_lakehouse.genre_performance
ORDER BY total_votes DESC;

-- Query 6: Decades where runtime grew the most (year over year change)
SELECT
  decade,
  avg_runtime_mins,
  LAG(avg_runtime_mins) OVER (ORDER BY decade) AS prev_decade_runtime,
  ROUND(avg_runtime_mins - LAG(avg_runtime_mins) OVER (ORDER BY decade), 1) AS runtime_change_mins
FROM imdb_lakehouse.decade_trends
ORDER BY decade;
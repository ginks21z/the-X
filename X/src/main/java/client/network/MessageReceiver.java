package client.network;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import server.database.daos.TweetDao;
import shared.models.Tweet;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.Socket;
import java.util.List;
import java.util.function.Consumer;

public class MessageReceiver {
    private final Socket socket;
    private final BufferedReader reader;
    private final ObjectMapper objectMapper;
    private final TweetDao tweetDao;
    private volatile boolean running = true;

    // Callback interfaces for different message types
    private Consumer<List<Tweet>> onTweetsReceived;
    private Consumer<Tweet> onTweetCreated;
    private Consumer<String> onError;
    private Consumer<String> onInfo;

    public MessageReceiver(Socket socket) {
        this.socket = socket;
        this.objectMapper = new ObjectMapper();
        this.tweetDao = new TweetDao();

        try {
            this.reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        } catch (IOException e) {
            throw new RuntimeException("Failed to initialize MessageReceiver", e);
        }
    }

    public void start() {
        Thread receiverThread = new Thread(this::listenForMessages);
        receiverThread.setDaemon(true);
        receiverThread.start();
    }

    private void listenForMessages() {
        while (running && !socket.isClosed()) {
            try {
                String message = reader.readLine();
                if (message == null) {
                    break; // Connection closed
                }
                processMessage(message);
            } catch (IOException e) {
                if (running) {
                    handleError("Connection error: " + e.getMessage());
                }
                break;
            }
        }
    }

    private void processMessage(String jsonMessage) {
        try {
            JsonNode root = objectMapper.readTree(jsonMessage);
            String type = root.get("type").asText();

            switch (type) {
                case "SEARCH_TWEETS":
                    handleSearchTweets(root);
                    break;
                case "CREATE_TWEET":
                    handleCreateTweet(root);
                    break;
                case "GET_TWEET":
                    handleGetTweet(root);
                    break;
                case "GET_USER_TWEETS":
                    handleGetUserTweets(root);
                    break;
                case "GET_REPLIES":
                    handleGetReplies(root);
                    break;
                case "GET_FEED":
                    handleGetFeed(root);
                    break;
                case "DELETE_TWEET":
                    handleDeleteTweet(root);
                    break;
                case "UPDATE_TWEET":
                    handleUpdateTweet(root);
                    break;
                case "LIKE_TWEET":
                    handleLikeTweet(root);
                    break;
                case "UNLIKE_TWEET":
                    handleUnlikeTweet(root);
                    break;
                default:
                    handleInfo("Unknown message type: " + type);
            }
        } catch (JsonProcessingException e) {
            handleError("Invalid JSON message: " + e.getMessage());
        } catch (Exception e) {
            handleError("Error processing message: " + e.getMessage());
        }
    }

    private void handleSearchTweets(JsonNode root) {
        String keyword = root.get("keyword").asText();
        int limit = root.has("limit") ? root.get("limit").asInt() : 20;

        List<Tweet> tweets = tweetDao.findTweetsByKeyword(keyword, limit);
        if (onTweetsReceived != null) {
            onTweetsReceived.accept(tweets);
        }
    }

    private void handleCreateTweet(JsonNode root) {
        try {
            Tweet tweet = objectMapper.treeToValue(root.get("tweet"), Tweet.class);
            boolean success = tweetDao.createTweet(tweet);

            if (success && onTweetCreated != null) {
                onTweetCreated.accept(tweet);
            } else if (!success) {
                handleError("Failed to create tweet");
            }
        } catch (JsonProcessingException e) {
            handleError("Invalid tweet data: " + e.getMessage());
        }
    }

    private void handleGetTweet(JsonNode root) {
        int tweetId = root.get("tweetId").asInt();
        Tweet tweet = tweetDao.getTweetById(tweetId);

        if (tweet != null && onTweetsReceived != null) {
            onTweetsReceived.accept(List.of(tweet));
        } else if (tweet == null) {
            handleInfo("Tweet not found: " + tweetId);
        }
    }

    private void handleGetUserTweets(JsonNode root) {
        int userId = root.get("userId").asInt();
        List<Tweet> tweets = tweetDao.getTweetByUserId(userId);

        if (onTweetsReceived != null) {
            onTweetsReceived.accept(tweets);
        }
    }

    private void handleGetReplies(JsonNode root) {
        int tweetId = root.get("tweetId").asInt();
        List<Tweet> replies = tweetDao.getRepliesForTweet(tweetId);

        if (onTweetsReceived != null) {
            onTweetsReceived.accept(replies);
        }
    }

    private void handleGetFeed(JsonNode root) {
        int userId = root.get("userId").asInt();
        int limit = root.has("limit") ? root.get("limit").asInt() : 50;

        List<Tweet> feed = tweetDao.getFeedForUser(userId, limit);
        if (onTweetsReceived != null) {
            onTweetsReceived.accept(feed);
        }
    }

    private void handleDeleteTweet(JsonNode root) {
        int tweetId = root.get("tweetId").asInt();
        int userId = root.get("userId").asInt();

        boolean success = tweetDao.deleteTweet(tweetId, userId);
        if (success) {
            handleInfo("Tweet deleted successfully: " + tweetId);
        } else {
            handleError("Failed to delete tweet: " + tweetId);
        }
    }

    private void handleUpdateTweet(JsonNode root) {
        int tweetId = root.get("tweetId").asInt();
        int userId = root.get("userId").asInt();
        String newContent = root.get("content").asText();

        boolean success = tweetDao.updateTweet(tweetId, userId, newContent);
        if (success) {
            handleInfo("Tweet updated successfully: " + tweetId);
        } else {
            handleError("Failed to update tweet: " + tweetId);
        }
    }

    private void handleLikeTweet(JsonNode root) {
        // Assuming you have a LikeDao, implement accordingly
        int tweetId = root.get("tweetId").asInt();
        int userId = root.get("userId").asInt();
        handleInfo("Like tweet functionality - implement with LikeDao");
    }

    private void handleUnlikeTweet(JsonNode root) {
        // Assuming you have a LikeDao, implement accordingly
        int tweetId = root.get("tweetId").asInt();
        int userId = root.get("userId").asInt();
        handleInfo("Unlike tweet functionality - implement with LikeDao");
    }

    private void handleError(String errorMessage) {
        System.err.println("Error: " + errorMessage);
        if (onError != null) {
            onError.accept(errorMessage);
        }
    }

    private void handleInfo(String infoMessage) {
        System.out.println("Info: " + infoMessage);
        if (onInfo != null) {
            onInfo.accept(infoMessage);
        }
    }

    // Callback setters
    public void setOnTweetsReceived(Consumer<List<Tweet>> callback) {
        this.onTweetsReceived = callback;
    }

    public void setOnTweetCreated(Consumer<Tweet> callback) {
        this.onTweetCreated = callback;
    }

    public void setOnError(Consumer<String> callback) {
        this.onError = callback;
    }

    public void setOnInfo(Consumer<String> callback) {
        this.onInfo = callback;
    }

    public void stop() {
        running = false;
        try {
            if (reader != null) {
                reader.close();
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    // Helper method to parse incoming JSON messages
    public JsonNode parseMessage(String jsonMessage) throws JsonProcessingException {
        return objectMapper.readTree(jsonMessage);
    }

    // Method to check if receiver is still running
    public boolean isRunning() {
        return running && !socket.isClosed();
    }
}
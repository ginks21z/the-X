package client.network;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import shared.models.Tweet;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.net.Socket;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class MessageSender {
    private final Socket socket;
    private final BufferedWriter writer;
    private final ObjectMapper objectMapper;
    private final BlockingQueue<String> messageQueue;
    private volatile boolean running = true;
    private Thread senderThread;

    public MessageSender(Socket socket) {
        this.socket = socket;
        this.objectMapper = new ObjectMapper();
        this.messageQueue = new LinkedBlockingQueue<>();
        try {
            this.writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));
        } catch (IOException e) {
            throw new RuntimeException("Failed to initialize MessageSender", e);
        }
    }
    public void start() {
        senderThread = new Thread(this::processQueue);
        senderThread.setDaemon(true);
        senderThread.start();
    }
    private void processQueue() {
        while (running && !socket.isClosed()) {
            try {
                String message = messageQueue.take();
                sendMessageImmediate(message);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (IOException e) {
                if (running) {
                    System.err.println("Error sending message: " + e.getMessage());
                }
                break;
            }
        }
    }
    private synchronized void sendMessageImmediate(String message) throws IOException {
        if (!socket.isClosed() && writer != null) {
            writer.write(message);
            writer.newLine();
            writer.flush();
        }
    }
    public void sendMessage(String jsonMessage) {
        if (running && !socket.isClosed()) {
            messageQueue.offer(jsonMessage);
        } else {
            System.err.println("Cannot send message: connection is closed");
        }
    }
    public void sendMessage(ObjectNode jsonNode) {
        try {
            String jsonString = objectMapper.writeValueAsString(jsonNode);
            sendMessage(jsonString);
        } catch (JsonProcessingException e) {
            System.err.println("Error serializing JSON: " + e.getMessage());
        }
    }
    public void searchTweets(String keyword, int limit) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "SEARCH_TWEETS");
        message.put("keyword", keyword);
        message.put("limit", limit);
        sendMessage(message);
    }
    public void searchTweets(String keyword) {
        searchTweets(keyword, 20); // Default limit
    }
    public void createTweet(Tweet tweet) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "CREATE_TWEET");
        try {
            message.set("tweet", objectMapper.valueToTree(tweet));
            sendMessage(message);
        } catch (IllegalArgumentException e) {
            System.err.println("Error converting tweet to JSON: " + e.getMessage());
        }
    }
    public void createTweet(int userId, String content) {
        Tweet tweet = new Tweet();
        tweet.setUserId(userId);
        tweet.setContent(content);
        createTweet(tweet);
    }
    public void createReply(int userId, String content, int replyToTweetId) {
        Tweet tweet = new Tweet();
        tweet.setUserId(userId);
        tweet.setContent(content);
        tweet.setReplyToTweetId(replyToTweetId);
        createTweet(tweet);
    }
    public void createRetweet(int userId, int retweetOfTweetId) {
        Tweet tweet = new Tweet();
        tweet.setUserId(userId);
        tweet.setContent(""); // Retweets typically don't have content
        tweet.setRetweetOfTweetId(retweetOfTweetId);
        createTweet(tweet);
    }
    public void getTweetById(int tweetId) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "GET_TWEET");
        message.put("tweetId", tweetId);
        sendMessage(message);
    }
    public void getUserTweets(int userId) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "GET_USER_TWEETS");
        message.put("userId", userId);
        sendMessage(message);
    }
    public void getRepliesForTweet(int tweetId) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "GET_REPLIES");
        message.put("tweetId", tweetId);
        sendMessage(message);
    }
    public void getFeedForUser(int userId, int limit) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "GET_FEED");
        message.put("userId", userId);
        message.put("limit", limit);
        sendMessage(message);
    }
    public void getFeedForUser(int userId) {
        getFeedForUser(userId, 50);
    }
    public void deleteTweet(int tweetId, int userId) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "DELETE_TWEET");
        message.put("tweetId", tweetId);
        message.put("userId", userId);
        sendMessage(message);
    }
    public void updateTweet(int tweetId, int userId, String newContent) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "UPDATE_TWEET");
        message.put("tweetId", tweetId);
        message.put("userId", userId);
        message.put("content", newContent);
        sendMessage(message);
    }
    public void likeTweet(int tweetId, int userId) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "LIKE_TWEET");
        message.put("tweetId", tweetId);
        message.put("userId", userId);
        sendMessage(message);
    }
    public void unlikeTweet(int tweetId, int userId) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "UNLIKE_TWEET");
        message.put("tweetId", tweetId);
        message.put("userId", userId);
        sendMessage(message);
    }
    public void sendCustomMessage(String type, ObjectNode data) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", type);
        message.setAll(data);
        sendMessage(message);
    }
    public void sendRawJson(String type, String key, String value) {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", type);
        message.put(key, value);
        sendMessage(message);
    }
    public void sendPing() {
        ObjectNode message = objectMapper.createObjectNode();
        message.put("type", "PING");
        message.put("timestamp", System.currentTimeMillis());
        sendMessage(message);
    }

    public int getQueueSize() {
        return messageQueue.size();
    }

    public boolean isRunning() {
        return running && !socket.isClosed();
    }

    public void stop() {
        running = false;
        if (senderThread != null) {
            senderThread.interrupt();
        }
        try {
            if (writer != null) {
                writer.close();
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
    public boolean sendUrgentMessage(String jsonMessage) {
        try {
            if (!socket.isClosed() && writer != null) {
                sendMessageImmediate(jsonMessage);
                return true;
            }
        } catch (IOException e) {
            System.err.println("Error sending urgent message: " + e.getMessage());
        }
        return false;
    }
}
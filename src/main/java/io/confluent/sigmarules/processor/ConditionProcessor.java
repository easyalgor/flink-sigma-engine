package io.confluent.sigmarules.processor;

import java.util.Map;
import java.util.Stack;

import org.slf4j.LoggerFactory;

import io.confluent.ruleengine.enums.ConditionOp;
import io.confluent.ruleengine.models.EventResult;
import org.slf4j.Logger;

/**
 * Responsibilities
 * Recursively group conditions within braces
 * Manage conditions like AND, OR and NOT
 * Detect aggregated conditions which has markers
 * Build a parsed condition and use it with the result
 */

public class ConditionProcessor {

    private String conditionStatement;
    private String posFix;
    private Map<String, Integer> PRECEDENCE = Map.of("and", 2, "or", 1, "not", 3, "!", 3);

    private Logger log = LoggerFactory.getLogger(ConditionProcessor.class);

    public ConditionProcessor(String condition) {
        this.conditionStatement = condition;
        this.posFix = this.parse();

    }

    private String parse() {
        StringBuilder outputQueue = new StringBuilder();
        Stack<String> stack = new Stack<>();

        for (String token : this.conditionStatement.split(" ")) {
            if (PRECEDENCE.containsKey(token)) {
                while (!stack.isEmpty()
                        && PRECEDENCE.containsKey(stack.peek())
                        && (isRightAssociative(token) && PRECEDENCE.get(stack.peek()) > PRECEDENCE.get(token)
                                || !isRightAssociative(token)
                                        && PRECEDENCE.get(stack.peek()) >= PRECEDENCE.get(token))) {
                    outputQueue.append(stack.pop()).append(" ");
                }
                stack.push(token);
            } else if (token.equals("(")) {
                stack.push(token);
            } else if (token.equals(")")) {
                while (!stack.isEmpty() && !stack.peek().equals("(")) {
                    outputQueue.append(stack.pop()).append(" ");
                }
                if (!stack.isEmpty() && stack.peek().equals("(")) {
                    stack.pop();
                }
            } else {
                outputQueue.append(token).append(" ");
            }
        }

        while (!stack.isEmpty()) {
            outputQueue.append(stack.pop()).append(" ");
        }

        return outputQueue.toString().trim();
    }

    private boolean isRightAssociative(String op) {
        return op.equals("not") || op.equals("!");
    }

    public boolean processCondition(EventResult event) {
        Stack<Boolean> stack = new Stack<>();

        for (String expr : this.posFix.split("\\s+")) {
            expr = expr.trim().toLowerCase();
            if (expr.isEmpty())
                continue;

            if (PRECEDENCE.containsKey(expr)) {
                ConditionOp cop = ConditionOp.fromString(expr);
                switch (cop) {
                    case OR: {
                        boolean right = stack.pop();
                        boolean left = stack.pop();
                        stack.push(left || right);
                        break;
                    }
                    case AND: {
                        boolean right = stack.pop();
                        boolean left = stack.pop();
                        stack.push(left && right);
                        break;
                    }
                    case NOT:
                        stack.push(!stack.pop());
                        break;
                    default:
                        log.warn("Unknown operator detected: " + expr);
                        break;
                }
            } else {
                Boolean value = event.getSelectionsResult().get(expr);
                if (value == null) {
                    log.warn("Unknown token or missing key: " + expr);
                    log.info("Adding the false as default value for unknowfields ");
                    // Adding the false as default value for unknowfields
                    value = false;
                }
                stack.push(value);
            }
        }

        if (stack.size() != 1) {
            log.error("Invalid expression evaluation. Stack: " + stack);
            throw new IllegalStateException("Invalid condition evaluation");
        }

        return stack.pop();
    }

}

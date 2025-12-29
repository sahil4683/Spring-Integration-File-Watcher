package com.example.demo;

import org.springframework.stereotype.Component;

import java.io.File;

@Component
public class ProcessFileData {

    public void onRecived(File file) {
        System.out.println("Processing file: " + file.getName());
        System.out.println("File path: " + file.getAbsolutePath());
        System.out.println("File size: " + file.length() + " bytes");
        
        // Add your file processing logic here
    }
}

